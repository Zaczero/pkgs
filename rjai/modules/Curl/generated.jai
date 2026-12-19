// Generated from the pinned libcurl headers. See provider.md.

LIBCURL_COPYRIGHT :: "Daniel Stenberg, <daniel@haxx.se>.";

LIBCURL_VERSION :: "8.23.0";

LIBCURL_VERSION_MAJOR :: cast(s32) 8;
LIBCURL_VERSION_MINOR :: cast(s32) 23;
LIBCURL_VERSION_PATCH :: cast(s32) 0;

LIBCURL_VERSION_NUM :: cast(s32) 530176;

LIBCURL_TIMESTAMP :: "2026-10-14";

#if OS == .WINDOWS {
    CURL_FORMAT_CURL_OFF_T :: "lld";
    CURL_FORMAT_CURL_OFF_TU :: "llu";
    CURL_SOCKET_BAD :: cast(u64) 0xffffffffffffffff;
    curl_socklen_t :: s32;
    curl_socket_t :: u64;
} else {
CURL_FORMAT_CURL_OFF_T :: "ld";
CURL_FORMAT_CURL_OFF_TU :: "lu";

CURL_PULL_SYS_TYPES_H :: cast(s32) 1;
CURL_PULL_SYS_SOCKET_H :: cast(s32) 1;

CURL_SOCKET_BAD :: cast(s32) -1;
curl_socklen_t :: u32;
curl_socket_t :: s32;
}

CURLSSLBACKEND_AWSLC :: curl_sslbackend.OPENSSL;
CURLSSLBACKEND_BORINGSSL :: curl_sslbackend.OPENSSL;
CURLSSLBACKEND_LIBRESSL :: curl_sslbackend.OPENSSL;

CURLSSLBACKEND_CYASSL :: curl_sslbackend.WOLFSSL;
CURLSSLBACKEND_DARWINSSL :: curl_sslbackend.SECURETRANSPORT;

CURLFOLLOW_ALL :: cast(curl_long) 1;

CURLFOLLOW_OBEYCODE :: cast(curl_long) 2;

CURLFOLLOW_FIRSTONLY :: cast(curl_long) 3;

CURL_HTTPPOST_FILENAME :: cast(s32) 1;

CURL_HTTPPOST_READFILE :: cast(s32) 2;

CURL_HTTPPOST_PTRNAME :: cast(s32) 4;

CURL_HTTPPOST_PTRCONTENTS :: cast(s32) 8;

CURL_HTTPPOST_BUFFER :: cast(s32) 16;

CURL_HTTPPOST_PTRBUFFER :: cast(s32) 32;

CURL_HTTPPOST_CALLBACK :: cast(s32) 64;

CURL_HTTPPOST_LARGE :: cast(s32) 128;

CURL_PROGRESSFUNC_CONTINUE :: cast(s32) 268435457;

CURL_MAX_READ_SIZE :: cast(s32) 10485760;

CURL_MAX_WRITE_SIZE :: cast(s32) 16384;

CURL_MAX_HTTP_HEADER :: cast(s32) 102400;

CURL_WRITEFUNC_PAUSE :: cast(s32) 268435457;

CURL_WRITEFUNC_ERROR :: cast(u32) 0xffffffff;

CURLFINFOFLAG_KNOWN_FILENAME :: cast(s32) 1;
CURLFINFOFLAG_KNOWN_FILETYPE :: cast(s32) 2;
CURLFINFOFLAG_KNOWN_TIME :: cast(s32) 4;
CURLFINFOFLAG_KNOWN_PERM :: cast(s32) 8;
CURLFINFOFLAG_KNOWN_UID :: cast(s32) 16;
CURLFINFOFLAG_KNOWN_GID :: cast(s32) 32;
CURLFINFOFLAG_KNOWN_SIZE :: cast(s32) 64;
CURLFINFOFLAG_KNOWN_HLINKCOUNT :: cast(s32) 128;

CURL_CHUNK_BGN_FUNC_OK :: cast(s32) 0;
CURL_CHUNK_BGN_FUNC_FAIL :: cast(s32) 1;
CURL_CHUNK_BGN_FUNC_SKIP :: cast(s32) 2;

CURL_CHUNK_END_FUNC_OK :: cast(s32) 0;
CURL_CHUNK_END_FUNC_FAIL :: cast(s32) 1;

CURL_FNMATCHFUNC_MATCH :: cast(s32) 0;
CURL_FNMATCHFUNC_NOMATCH :: cast(s32) 1;
CURL_FNMATCHFUNC_FAIL :: cast(s32) 2;

CURL_SEEKFUNC_OK :: cast(s32) 0;
CURL_SEEKFUNC_FAIL :: cast(s32) 1;
CURL_SEEKFUNC_CANTSEEK :: cast(s32) 2;

CURL_READFUNC_ABORT :: cast(s32) 268435456;

CURL_READFUNC_PAUSE :: cast(s32) 268435457;

CURL_TRAILERFUNC_OK :: cast(s32) 0;

CURL_TRAILERFUNC_ABORT :: cast(s32) 1;

CURL_SOCKOPT_OK :: cast(s32) 0;
CURL_SOCKOPT_ERROR :: cast(s32) 1;

CURL_SOCKOPT_ALREADY_CONNECTED :: cast(s32) 2;

CURL_PREREQFUNC_OK :: cast(s32) 0;

CURL_PREREQFUNC_ABORT :: cast(s32) 1;

CURLE_FUNCTION_NOT_FOUND :: CURLcode.CURLE_OBSOLETE41;

CURLE_HTTP_POST_ERROR :: CURLcode.CURLE_OBSOLETE34;

CURLE_OBSOLETE16 :: CURLcode.CURLE_HTTP2;

CURLE_OBSOLETE10 :: CURLcode.CURLE_FTP_ACCEPT_FAILED;
CURLE_OBSOLETE12 :: CURLcode.CURLE_FTP_ACCEPT_TIMEOUT;

CURLOPT_ENCODING :: CURLoption.ACCEPT_ENCODING;
CURLE_FTP_WEIRD_SERVER_REPLY :: CURLcode.CURLE_WEIRD_SERVER_REPLY;

CURLE_SSL_CACERT :: CURLcode.CURLE_PEER_FAILED_VERIFICATION;

CURLE_UNKNOWN_TELNET_OPTION :: CURLcode.CURLE_UNKNOWN_OPTION;

CURLE_TELNET_OPTION_SYNTAX :: CURLcode.CURLE_SETOPT_OPTION_SYNTAX;

CURLE_SSL_PEER_CERTIFICATE :: CURLcode.CURLE_PEER_FAILED_VERIFICATION;

CURLE_OBSOLETE :: CURLcode.CURLE_OBSOLETE50;
CURLE_BAD_PASSWORD_ENTERED :: CURLcode.CURLE_OBSOLETE46;
CURLE_BAD_CALLING_ORDER :: CURLcode.CURLE_OBSOLETE44;
CURLE_FTP_USER_PASSWORD_INCORRECT :: CURLE_OBSOLETE10;
CURLE_FTP_CANT_RECONNECT :: CURLE_OBSOLETE16;
CURLE_FTP_COULDNT_GET_SIZE :: CURLcode.CURLE_OBSOLETE32;
CURLE_FTP_COULDNT_SET_ASCII :: CURLcode.CURLE_OBSOLETE29;
CURLE_FTP_WEIRD_USER_REPLY :: CURLE_OBSOLETE12;
CURLE_FTP_WRITE_ERROR :: CURLcode.CURLE_OBSOLETE20;
CURLE_LIBRARY_NOT_FOUND :: CURLcode.CURLE_OBSOLETE40;
CURLE_MALFORMAT_USER :: CURLcode.CURLE_OBSOLETE24;
CURLE_SHARE_IN_USE :: CURLcode.CURLE_OBSOLETE57;
CURLE_URL_MALFORMAT_USER :: CURLcode.CURLE_NOT_BUILT_IN;

CURLE_FTP_ACCESS_DENIED :: CURLcode.CURLE_REMOTE_ACCESS_DENIED;
CURLE_FTP_COULDNT_SET_BINARY :: CURLcode.CURLE_FTP_COULDNT_SET_TYPE;
CURLE_FTP_QUOTE_ERROR :: CURLcode.CURLE_QUOTE_ERROR;
CURLE_TFTP_DISKFULL :: CURLcode.CURLE_REMOTE_DISK_FULL;
CURLE_TFTP_EXISTS :: CURLcode.CURLE_REMOTE_FILE_EXISTS;
CURLE_HTTP_RANGE_ERROR :: CURLcode.CURLE_RANGE_ERROR;
CURLE_FTP_SSL_FAILED :: CURLcode.CURLE_USE_SSL_FAILED;

CURLE_OPERATION_TIMEOUTED :: CURLcode.CURLE_OPERATION_TIMEDOUT;
CURLE_HTTP_NOT_FOUND :: CURLcode.CURLE_HTTP_RETURNED_ERROR;
CURLE_HTTP_PORT_FAILED :: CURLcode.CURLE_INTERFACE_FAILED;
CURLE_FTP_COULDNT_STOR_FILE :: CURLcode.CURLE_UPLOAD_FAILED;
CURLE_FTP_PARTIAL_FILE :: CURLcode.CURLE_PARTIAL_FILE;
CURLE_FTP_BAD_DOWNLOAD_RESUME :: CURLcode.CURLE_BAD_DOWNLOAD_RESUME;
CURLE_LDAP_INVALID_URL :: CURLcode.CURLE_OBSOLETE62;
CURLE_CONV_REQD :: CURLcode.CURLE_OBSOLETE76;
CURLE_CONV_FAILED :: CURLcode.CURLE_OBSOLETE75;

CURLE_ALREADY_COMPLETE :: cast(s32) 99999;

CURLOPT_FILE :: CURLoption.WRITEDATA;
CURLOPT_INFILE :: CURLoption.READDATA;
CURLOPT_WRITEHEADER :: CURLoption.HEADERDATA;

CURLOPT_WRITEINFO :: CURLOPT_OBSOLETE40;
CURLOPT_CLOSEPOLICY :: CURLOPT_OBSOLETE72;
CURLOPT_OBSOLETE72 :: cast(s32) 9999;
CURLOPT_OBSOLETE40 :: cast(s32) 9999;

CURLPROXY_HTTP :: cast(curl_long) 0;

CURLPROXY_HTTP_1_0 :: cast(curl_long) 1;

CURLPROXY_HTTPS :: cast(curl_long) 2;

CURLPROXY_HTTPS2 :: cast(curl_long) 3;

CURLPROXY_SOCKS4 :: cast(curl_long) 4;

CURLPROXY_SOCKS5 :: cast(curl_long) 5;
CURLPROXY_SOCKS4A :: cast(curl_long) 6;
CURLPROXY_SOCKS5_HOSTNAME :: cast(curl_long) 7;

CURLPROXY_HTTPS3 :: cast(curl_long) 8;

CURLAUTH_NONE :: cast(curl_ulong) 0x0;
CURLAUTH_BASIC :: cast(curl_ulong) 0x1;
CURLAUTH_DIGEST :: cast(curl_ulong) 0x2;
CURLAUTH_NEGOTIATE :: cast(curl_ulong) 0x4;

CURLAUTH_GSSNEGOTIATE :: CURLAUTH_NEGOTIATE;

CURLAUTH_GSSAPI :: CURLAUTH_NEGOTIATE;
CURLAUTH_NTLM :: cast(curl_ulong) 0x8;
CURLAUTH_DIGEST_IE :: cast(curl_ulong) 0x10;

CURLAUTH_NTLM_WB :: cast(curl_ulong) 0x20;

CURLAUTH_BEARER :: cast(curl_ulong) 0x40;
CURLAUTH_AWS_SIGV4 :: cast(curl_ulong) 0x80;
CURLAUTH_HTTPSIG :: cast(curl_ulong) 0x100;
CURLAUTH_ONLY :: cast(curl_ulong) 0x80000000;
CURLAUTH_ANY :: cast(curl_ulong) 0xfffffeef;
CURLAUTH_ANYSAFE :: cast(curl_ulong) 0xfffffeee;

CURLHTTPSIG_NONE :: cast(curl_long) 0;
CURLHTTPSIG_ED25519 :: cast(curl_long) 1;
CURLHTTPSIG_HMAC_SHA256 :: cast(curl_long) 2;

CURLSSH_AUTH_ANY :: cast(curl_ulong) 0xffffffff;
CURLSSH_AUTH_NONE :: cast(curl_long) 0;
CURLSSH_AUTH_PUBLICKEY :: cast(curl_long) 1;
CURLSSH_AUTH_PASSWORD :: cast(curl_long) 2;
CURLSSH_AUTH_HOST :: cast(curl_long) 4;
CURLSSH_AUTH_KEYBOARD :: cast(curl_long) 8;
CURLSSH_AUTH_AGENT :: cast(curl_long) 16;
CURLSSH_AUTH_GSSAPI :: cast(curl_long) 32;
CURLSSH_AUTH_DEFAULT :: CURLSSH_AUTH_ANY;

CURLGSSAPI_DELEGATION_NONE :: cast(curl_long) 0;
CURLGSSAPI_DELEGATION_POLICY_FLAG :: cast(curl_long) 1;
CURLGSSAPI_DELEGATION_FLAG :: cast(curl_long) 2;

CURL_ERROR_SIZE :: cast(s32) 256;

CURLUSESSL_NONE :: cast(curl_long) 0;
CURLUSESSL_TRY :: cast(curl_long) 1;
CURLUSESSL_CONTROL :: cast(curl_long) 2;
CURLUSESSL_ALL :: cast(curl_long) 3;

CURLSSLOPT_ALLOW_BEAST :: cast(curl_long) 1;

CURLSSLOPT_NO_REVOKE :: cast(curl_long) 2;

CURLSSLOPT_NO_PARTIALCHAIN :: cast(curl_long) 4;

CURLSSLOPT_REVOKE_BEST_EFFORT :: cast(curl_long) 8;

CURLSSLOPT_NATIVE_CA :: cast(curl_long) 16;

CURLSSLOPT_AUTO_CLIENT_CERT :: cast(curl_long) 32;

CURLSSLOPT_EARLYDATA :: cast(curl_long) 64;

CURL_HET_DEFAULT :: cast(curl_long) 200;

CURL_UPKEEP_INTERVAL_DEFAULT :: cast(curl_long) 60000;

CURLFTPSSL_NONE :: CURLUSESSL_NONE;
CURLFTPSSL_TRY :: CURLUSESSL_TRY;
CURLFTPSSL_CONTROL :: CURLUSESSL_CONTROL;
CURLFTPSSL_ALL :: CURLUSESSL_ALL;
CURLFTPSSL_LAST :: curl_usessl.CURLUSESSL_LAST;
curl_ftpssl :: curl_usessl;

CURLFTPSSL_CCC_NONE :: cast(curl_long) 0;
CURLFTPSSL_CCC_PASSIVE :: cast(curl_long) 1;
CURLFTPSSL_CCC_ACTIVE :: cast(curl_long) 2;

CURLFTPAUTH_DEFAULT :: cast(curl_long) 0;
CURLFTPAUTH_SSL :: cast(curl_long) 1;
CURLFTPAUTH_TLS :: cast(curl_long) 2;

CURLFTP_CREATE_DIR_NONE :: cast(curl_long) 0;
CURLFTP_CREATE_DIR :: cast(curl_long) 1;

CURLFTP_CREATE_DIR_RETRY :: cast(curl_long) 2;

CURLFTPMETHOD_DEFAULT :: cast(curl_long) 0;
CURLFTPMETHOD_MULTICWD :: cast(curl_long) 1;

CURLFTPMETHOD_NOCWD :: cast(curl_long) 2;
CURLFTPMETHOD_SINGLECWD :: cast(curl_long) 3;

CURLHEADER_UNIFIED :: cast(curl_long) 0;
CURLHEADER_SEPARATE :: cast(curl_long) 1;

CURLALTSVC_READONLYFILE :: cast(curl_long) 4;
CURLALTSVC_H1 :: cast(curl_long) 8;
CURLALTSVC_H2 :: cast(curl_long) 16;
CURLALTSVC_H3 :: cast(curl_long) 32;

CURLULFLAG_ANSWERED :: cast(curl_long) 1;
CURLULFLAG_DELETED :: cast(curl_long) 2;
CURLULFLAG_DRAFT :: cast(curl_long) 4;
CURLULFLAG_FLAGGED :: cast(curl_long) 8;
CURLULFLAG_SEEN :: cast(curl_long) 16;

CURLHSTS_ENABLE :: cast(curl_long) 1;
CURLHSTS_READONLYFILE :: cast(curl_long) 2;

CURLPROTO_HTTP :: cast(curl_long) 1;
CURLPROTO_HTTPS :: cast(curl_long) 2;
CURLPROTO_FTP :: cast(curl_long) 4;
CURLPROTO_FTPS :: cast(curl_long) 8;
CURLPROTO_SCP :: cast(curl_long) 16;
CURLPROTO_SFTP :: cast(curl_long) 32;
CURLPROTO_TELNET :: cast(curl_long) 64;
CURLPROTO_LDAP :: cast(curl_long) 128;
CURLPROTO_LDAPS :: cast(curl_long) 256;
CURLPROTO_DICT :: cast(curl_long) 512;
CURLPROTO_FILE :: cast(curl_long) 1024;
CURLPROTO_TFTP :: cast(curl_long) 2048;
CURLPROTO_IMAP :: cast(curl_long) 4096;
CURLPROTO_IMAPS :: cast(curl_long) 8192;
CURLPROTO_POP3 :: cast(curl_long) 16384;
CURLPROTO_POP3S :: cast(curl_long) 32768;
CURLPROTO_SMTP :: cast(curl_long) 65536;
CURLPROTO_SMTPS :: cast(curl_long) 131072;
CURLPROTO_RTSP :: cast(curl_long) 262144;
CURLPROTO_RTMP :: cast(curl_long) 524288;
CURLPROTO_RTMPT :: cast(curl_long) 1048576;
CURLPROTO_RTMPE :: cast(curl_long) 2097152;
CURLPROTO_RTMPTE :: cast(curl_long) 4194304;
CURLPROTO_RTMPS :: cast(curl_long) 8388608;
CURLPROTO_RTMPTS :: cast(curl_long) 16777216;
CURLPROTO_GOPHER :: cast(curl_long) 33554432;
CURLPROTO_SMB :: cast(curl_long) 67108864;
CURLPROTO_SMBS :: cast(curl_long) 134217728;
CURLPROTO_MQTT :: cast(curl_long) 268435456;
CURLPROTO_GOPHERS :: cast(curl_long) 536870912;
CURLPROTO_ALL :: cast(curl_ulong) 0xffffffff;

CURLOPTTYPE_LONG :: cast(s32) 0;
CURLOPTTYPE_OBJECTPOINT :: cast(s32) 10000;
CURLOPTTYPE_FUNCTIONPOINT :: cast(s32) 20000;
CURLOPTTYPE_OFF_T :: cast(s32) 30000;
CURLOPTTYPE_BLOB :: cast(s32) 40000;

CURLOPTTYPE_STRINGPOINT :: CURLOPTTYPE_OBJECTPOINT;

CURLOPTTYPE_SLISTPOINT :: CURLOPTTYPE_OBJECTPOINT;

CURLOPTTYPE_CBPOINT :: CURLOPTTYPE_OBJECTPOINT;

CURLOPTTYPE_VALUES :: CURLOPTTYPE_LONG;

CURLOPT_PROGRESSDATA :: CURLoption.XFERINFODATA;

CURLOPT_POST301 :: CURLoption.POSTREDIR;

CURLOPT_SSLKEYPASSWD :: CURLoption.KEYPASSWD;
CURLOPT_FTPAPPEND :: CURLoption.APPEND;
CURLOPT_FTPLISTONLY :: CURLoption.DIRLISTONLY;
CURLOPT_FTP_SSL :: CURLoption.USE_SSL;

CURLOPT_SSLCERTPASSWD :: CURLoption.KEYPASSWD;
CURLOPT_KRB4LEVEL :: CURLoption.KRBLEVEL;

CURLOPT_FTP_RESPONSE_TIMEOUT :: CURLoption.SERVER_RESPONSE_TIMEOUT;

CURLOPT_MAIL_RCPT_ALLLOWFAILS :: CURLoption.MAIL_RCPT_ALLOWFAILS;

CURL_IPRESOLVE_WHATEVER :: cast(curl_long) 0;

CURL_IPRESOLVE_V4 :: cast(curl_long) 1;
CURL_IPRESOLVE_V6 :: cast(curl_long) 2;

CURLOPT_RTSPHEADER :: CURLoption.HTTPHEADER;

CURL_HTTP_VERSION_NONE :: cast(curl_long) 0;

CURL_HTTP_VERSION_1_0 :: cast(curl_long) 1;
CURL_HTTP_VERSION_1_1 :: cast(curl_long) 2;
CURL_HTTP_VERSION_2_0 :: cast(curl_long) 3;
CURL_HTTP_VERSION_2TLS :: cast(curl_long) 4;

CURL_HTTP_VERSION_2_PRIOR_KNOWLEDGE :: cast(curl_long) 5;

CURL_HTTP_VERSION_3 :: cast(curl_long) 30;

CURL_HTTP_VERSION_3ONLY :: cast(curl_long) 31;

CURL_HTTP_VERSION_LAST :: cast(curl_long) 32;

CURL_HTTP_VERSION_2 :: CURL_HTTP_VERSION_2_0;

CURL_RTSPREQ_NONE :: cast(curl_long) 0;
CURL_RTSPREQ_OPTIONS :: cast(curl_long) 1;
CURL_RTSPREQ_DESCRIBE :: cast(curl_long) 2;
CURL_RTSPREQ_ANNOUNCE :: cast(curl_long) 3;
CURL_RTSPREQ_SETUP :: cast(curl_long) 4;
CURL_RTSPREQ_PLAY :: cast(curl_long) 5;
CURL_RTSPREQ_PAUSE :: cast(curl_long) 6;
CURL_RTSPREQ_TEARDOWN :: cast(curl_long) 7;
CURL_RTSPREQ_GET_PARAMETER :: cast(curl_long) 8;
CURL_RTSPREQ_SET_PARAMETER :: cast(curl_long) 9;
CURL_RTSPREQ_RECORD :: cast(curl_long) 10;
CURL_RTSPREQ_RECEIVE :: cast(curl_long) 11;
CURL_RTSPREQ_LAST :: cast(curl_long) 12;

CURL_NETRC_IGNORED :: cast(curl_long) 0;

CURL_NETRC_OPTIONAL :: cast(curl_long) 1;

CURL_NETRC_REQUIRED :: cast(curl_long) 2;

CURL_SSLVERSION_DEFAULT :: cast(curl_long) 0;
CURL_SSLVERSION_TLSv1 :: cast(curl_long) 1;
CURL_SSLVERSION_SSLv2 :: cast(curl_long) 2;
CURL_SSLVERSION_SSLv3 :: cast(curl_long) 3;
CURL_SSLVERSION_TLSv1_0 :: cast(curl_long) 4;
CURL_SSLVERSION_TLSv1_1 :: cast(curl_long) 5;
CURL_SSLVERSION_TLSv1_2 :: cast(curl_long) 6;
CURL_SSLVERSION_TLSv1_3 :: cast(curl_long) 7;

CURL_SSLVERSION_LAST :: cast(curl_long) 8;

CURL_SSLVERSION_MAX_NONE :: cast(curl_long) 0;
CURL_SSLVERSION_MAX_DEFAULT :: cast(curl_long) 65536;
CURL_SSLVERSION_MAX_TLSv1_0 :: cast(curl_long) 262144;
CURL_SSLVERSION_MAX_TLSv1_1 :: cast(curl_long) 327680;
CURL_SSLVERSION_MAX_TLSv1_2 :: cast(curl_long) 393216;
CURL_SSLVERSION_MAX_TLSv1_3 :: cast(curl_long) 458752;

CURL_SSLVERSION_MAX_LAST :: cast(curl_long) 524288;

CURL_TLSAUTH_NONE :: cast(curl_long) 0;
CURL_TLSAUTH_SRP :: cast(curl_long) 1;

CURL_REDIR_GET_ALL :: cast(curl_long) 0;
CURL_REDIR_POST_301 :: cast(curl_long) 1;
CURL_REDIR_POST_302 :: cast(curl_long) 2;
CURL_REDIR_POST_303 :: cast(curl_long) 4;
CURL_REDIR_POST_ALL :: cast(curl_long) 7;

CURL_TIMECOND_NONE :: cast(curl_long) 0;
CURL_TIMECOND_IFMODSINCE :: cast(curl_long) 1;
CURL_TIMECOND_IFUNMODSINCE :: cast(curl_long) 2;
CURL_TIMECOND_LASTMOD :: cast(curl_long) 3;

CURL_ZERO_TERMINATED :: cast(u64) 0xffffffffffffffff;

CURLMIMEOPT_FORMESCAPE :: cast(curl_long) 1;

CURLINFO_STRING :: cast(s32) 1048576;
CURLINFO_LONG :: cast(s32) 2097152;
CURLINFO_DOUBLE :: cast(s32) 3145728;
CURLINFO_SLIST :: cast(s32) 4194304;
CURLINFO_PTR :: cast(s32) 4194304;
CURLINFO_SOCKET :: cast(s32) 5242880;
CURLINFO_OFF_T :: cast(s32) 6291456;
CURLINFO_MASK :: cast(s32) 1048575;
CURLINFO_TYPEMASK :: cast(s32) 15728640;

CURLINFO_HTTP_CODE :: CURLINFO.RESPONSE_CODE;

CURL_GLOBAL_SSL :: cast(s32) 1;
CURL_GLOBAL_WINSOCK :: cast(s32) 2;
CURL_GLOBAL_WIN32 :: CURL_GLOBAL_WINSOCK;
CURL_GLOBAL_ALL :: cast(s32) 3;
CURL_GLOBAL_NOTHING :: cast(s32) 0;
CURL_GLOBAL_DEFAULT :: CURL_GLOBAL_ALL;
CURL_GLOBAL_ACK_EINTR :: cast(s32) 4;

CURLVERSION_NOW :: CURLversion.TWELFTH;

CURL_VERSION_IPV6 :: cast(s32) 1;
CURL_VERSION_KERBEROS4 :: cast(s32) 2;

CURL_VERSION_SSL :: cast(s32) 4;
CURL_VERSION_LIBZ :: cast(s32) 8;
CURL_VERSION_NTLM :: cast(s32) 16;
CURL_VERSION_GSSNEGOTIATE :: cast(s32) 32;

CURL_VERSION_DEBUG :: cast(s32) 64;
CURL_VERSION_ASYNCHDNS :: cast(s32) 128;
CURL_VERSION_SPNEGO :: cast(s32) 256;
CURL_VERSION_LARGEFILE :: cast(s32) 512;
CURL_VERSION_IDN :: cast(s32) 1024;

CURL_VERSION_SSPI :: cast(s32) 2048;
CURL_VERSION_CONV :: cast(s32) 4096;
CURL_VERSION_CURLDEBUG :: cast(s32) 8192;

CURL_VERSION_TLSAUTH_SRP :: cast(s32) 16384;
CURL_VERSION_NTLM_WB :: cast(s32) 32768;

CURL_VERSION_HTTP2 :: cast(s32) 65536;
CURL_VERSION_GSSAPI :: cast(s32) 131072;
CURL_VERSION_KERBEROS5 :: cast(s32) 262144;
CURL_VERSION_UNIX_SOCKETS :: cast(s32) 524288;
CURL_VERSION_PSL :: cast(s32) 1048576;

CURL_VERSION_HTTPS_PROXY :: cast(s32) 2097152;
CURL_VERSION_MULTI_SSL :: cast(s32) 4194304;
CURL_VERSION_BROTLI :: cast(s32) 8388608;
CURL_VERSION_ALTSVC :: cast(s32) 16777216;
CURL_VERSION_HTTP3 :: cast(s32) 33554432;
CURL_VERSION_ZSTD :: cast(s32) 67108864;
CURL_VERSION_UNICODE :: cast(s32) 134217728;
CURL_VERSION_HSTS :: cast(s32) 268435456;
CURL_VERSION_GSASL :: cast(s32) 536870912;
CURL_VERSION_THREADSAFE :: cast(s32) 1073741824;

CURLPAUSE_RECV :: cast(s32) 1;
CURLPAUSE_RECV_CONT :: cast(s32) 0;

CURLPAUSE_SEND :: cast(s32) 4;
CURLPAUSE_SEND_CONT :: cast(s32) 0;

CURLPAUSE_ALL :: cast(s32) 5;
CURLPAUSE_CONT :: cast(s32) 0;

CURL_BLOB_COPY :: cast(s32) 1;
CURL_BLOB_NOCOPY :: cast(s32) 0;

CURLM_CALL_MULTI_SOCKET :: CURLMcode.CALL_MULTI_PERFORM;

CURLPIPE_NOTHING :: cast(curl_long) 0;
CURLPIPE_HTTP1 :: cast(curl_long) 1;
CURLPIPE_MULTIPLEX :: cast(curl_long) 2;

CURL_WAIT_POLLIN :: cast(s32) 1;
CURL_WAIT_POLLPRI :: cast(s32) 2;
CURL_WAIT_POLLOUT :: cast(s32) 4;

CURL_POLL_NONE :: cast(s32) 0;
CURL_POLL_IN :: cast(s32) 1;
CURL_POLL_OUT :: cast(s32) 2;
CURL_POLL_INOUT :: cast(s32) 3;
CURL_POLL_REMOVE :: cast(s32) 4;

CURL_SOCKET_TIMEOUT :: CURL_SOCKET_BAD;

CURL_CSELECT_IN :: cast(s32) 1;
CURL_CSELECT_OUT :: cast(s32) 2;
CURL_CSELECT_ERR :: cast(s32) 4;

CURLMNWC_CLEAR_ALL :: cast(curl_long) 1;

CURLMNWC_CLEAR_CONNS :: cast(curl_long) 2;

CURLMNWC_CLEAR_DNS :: cast(curl_long) 4;

CURL_PUSH_OK :: cast(s32) 0;
CURL_PUSH_DENY :: cast(s32) 1;
CURL_PUSH_ERROROUT :: cast(s32) 2;

CURLMNOTIFY_INFO_READ :: cast(s32) 0;
CURLMNOTIFY_EASY_DONE :: cast(s32) 1;
CURLMNOTIFY_LAST :: cast(s32) 2;

CURLU_DEFAULT_PORT :: cast(s32) 1;
CURLU_NO_DEFAULT_PORT :: cast(s32) 2;

CURLU_DEFAULT_SCHEME :: cast(s32) 4;

CURLU_NON_SUPPORT_SCHEME :: cast(s32) 8;
CURLU_PATH_AS_IS :: cast(s32) 16;
CURLU_DISALLOW_USER :: cast(s32) 32;
CURLU_URLDECODE :: cast(s32) 64;
CURLU_URLENCODE :: cast(s32) 128;
CURLU_APPENDQUERY :: cast(s32) 256;
CURLU_GUESS_SCHEME :: cast(s32) 512;
CURLU_NO_AUTHORITY :: cast(s32) 1024;

CURLU_ALLOW_SPACE :: cast(s32) 2048;
CURLU_PUNYCODE :: cast(s32) 4096;
CURLU_PUNY2IDN :: cast(s32) 8192;
CURLU_GET_EMPTY :: cast(s32) 16384;

CURLU_NO_GUESS_SCHEME :: cast(s32) 32768;

CURLOT_FLAG_ALIAS :: cast(s32) 1;

CURLH_HEADER :: cast(s32) 1;
CURLH_TRAILER :: cast(s32) 2;
CURLH_CONNECT :: cast(s32) 4;
CURLH_1XX :: cast(s32) 8;
CURLH_PSEUDO :: cast(s32) 16;

CURLWS_TEXT :: cast(s32) 1;
CURLWS_BINARY :: cast(s32) 2;
CURLWS_CONT :: cast(s32) 4;
CURLWS_CLOSE :: cast(s32) 8;
CURLWS_PING :: cast(s32) 16;
CURLWS_OFFSET :: cast(s32) 32;

CURLWS_PONG :: cast(s32) 64;

CURLWS_RAW_MODE :: cast(curl_long) 1;
CURLWS_NOAUTOPONG :: cast(curl_long) 2;


curl_off_t :: s64;

CURL :: void;
CURLSH :: void;


curl_sslbackend :: enum u32 {
    NONE            :: 0;
    OPENSSL         :: 1;
    GNUTLS          :: 2;
    NSS             :: 3;
    OBSOLETE4       :: 4;
    GSKIT           :: 5;
    POLARSSL        :: 6;
    WOLFSSL         :: 7;
    SCHANNEL        :: 8;
    SECURETRANSPORT :: 9;
    AXTLS           :: 10;
    MBEDTLS         :: 11;
    MESALINK        :: 12;
    BEARSSL         :: 13;
    RUSTLS          :: 14;

    CURLSSLBACKEND_NONE            :: NONE;
    CURLSSLBACKEND_OPENSSL         :: OPENSSL;
    CURLSSLBACKEND_GNUTLS          :: GNUTLS;
    CURLSSLBACKEND_NSS             :: NSS;
    CURLSSLBACKEND_OBSOLETE4       :: OBSOLETE4;
    CURLSSLBACKEND_GSKIT           :: GSKIT;
    CURLSSLBACKEND_POLARSSL        :: POLARSSL;
    CURLSSLBACKEND_WOLFSSL         :: WOLFSSL;
    CURLSSLBACKEND_SCHANNEL        :: SCHANNEL;
    CURLSSLBACKEND_SECURETRANSPORT :: SECURETRANSPORT;
    CURLSSLBACKEND_AXTLS           :: AXTLS;
    CURLSSLBACKEND_MBEDTLS         :: MBEDTLS;
    CURLSSLBACKEND_MESALINK        :: MESALINK;
    CURLSSLBACKEND_BEARSSL         :: BEARSSL;
    CURLSSLBACKEND_RUSTLS          :: RUSTLS;
}

curl_slist :: struct {
    data: *u8;
    next: *curl_slist;
}

curl_httppost :: struct {
    next:           *curl_httppost;
    name:           *u8;
    namelength:     curl_long;
    contents:       *u8;
    contentslength: curl_long;

    buffer:         *u8;
    bufferlength:   curl_long;
    contenttype:    *u8;
    contentheader:  *curl_slist;
    more:           *curl_httppost;

    flags:          curl_long;

    showfilename:   *u8;

    userp:          *void;

    contentlen:     curl_off_t;
}

curl_progress_callback :: #type (clientp: *void, dltotal: float64, dlnow: float64, ultotal: float64, ulnow: float64) -> s32 #c_call;

curl_xferinfo_callback :: #type (clientp: *void, dltotal: curl_off_t, dlnow: curl_off_t, ultotal: curl_off_t, ulnow: curl_off_t) -> s32 #c_call;

curl_write_callback :: #type (buffer: *u8, size: u64, nitems: u64, outstream: *void) -> u64 #c_call;

curl_resolver_start_callback :: #type (resolver_state: *void, reserved: *void, userdata: *void) -> s32 #c_call;

curlfiletype :: enum u32 {
    FILE         :: 0;
    DIRECTORY    :: 1;
    SYMLINK      :: 2;
    DEVICE_BLOCK :: 3;
    DEVICE_CHAR  :: 4;
    NAMEDPIPE    :: 5;
    SOCKET       :: 6;
    DOOR         :: 7;

    UNKNOWN      :: 8;

    CURLFILETYPE_FILE         :: FILE;
    CURLFILETYPE_DIRECTORY    :: DIRECTORY;
    CURLFILETYPE_SYMLINK      :: SYMLINK;
    CURLFILETYPE_DEVICE_BLOCK :: DEVICE_BLOCK;
    CURLFILETYPE_DEVICE_CHAR  :: DEVICE_CHAR;
    CURLFILETYPE_NAMEDPIPE    :: NAMEDPIPE;
    CURLFILETYPE_SOCKET       :: SOCKET;
    CURLFILETYPE_DOOR         :: DOOR;

    CURLFILETYPE_UNKNOWN      :: UNKNOWN;
}

curl_fileinfo :: struct {
    filename:  *u8;
    filetype:  curlfiletype;
    time:      s64;
    perm:      u32;
    uid:       s32;
    gid:       s32;
    size:      curl_off_t;
    hardlinks: curl_long;

    strings:   struct {
        time:   *u8;
        perm:   *u8;
        user:   *u8;
        group:  *u8;
        target: *u8;
    };

    flags:     u32;

    b_data:    *u8;
    b_size:    u64;
    b_used:    u64;
}

curl_chunk_bgn_callback :: #type (transfer_info: *void, ptr: *void, remains: s32) -> curl_long #c_call;

curl_chunk_end_callback :: #type (ptr: *void) -> curl_long #c_call;

curl_fnmatch_callback :: #type (ptr: *void, pattern: *u8, _string: *u8) -> s32 #c_call;

curl_seek_callback :: #type (instream: *void, offset: curl_off_t, origin: s32) -> s32 #c_call;

curl_read_callback :: #type (buffer: *u8, size: u64, nitems: u64, instream: *void) -> u64 #c_call;

curl_trailer_callback :: #type (list: **curl_slist, userdata: *void) -> s32 #c_call;

curlsocktype :: enum u32 {
    IPCXN  :: 0;
    ACCEPT :: 1;
    LAST   :: 2;

    CURLSOCKTYPE_IPCXN  :: IPCXN;
    CURLSOCKTYPE_ACCEPT :: ACCEPT;
    CURLSOCKTYPE_LAST   :: LAST;
}

curl_sockopt_callback :: #type (clientp: *void, curlfd: curl_socket_t, purpose: curlsocktype) -> s32 #c_call;

sockaddr :: struct {
    #if OS == .MACOS {
        sa_len: u8;
        sa_family: u8;
    } else {
        sa_family: u16;
    }
    sa_data:   [14] u8;
}

curl_sockaddr :: struct {
    family:   s32;
    socktype: s32;
    protocol: s32;
    addrlen:  u32;

    addr:     sockaddr;
}

curl_opensocket_callback :: #type (clientp: *void, purpose: curlsocktype, address: *curl_sockaddr) -> curl_socket_t #c_call;

curl_closesocket_callback :: #type (clientp: *void, item: curl_socket_t) -> s32 #c_call;

curlioerr :: enum u32 {
    OK          :: 0;
    UNKNOWNCMD  :: 1;
    FAILRESTART :: 2;
    LAST        :: 3;

    CURLIOE_OK          :: OK;
    CURLIOE_UNKNOWNCMD  :: UNKNOWNCMD;
    CURLIOE_FAILRESTART :: FAILRESTART;
    CURLIOE_LAST        :: LAST;
}

curliocmd :: enum u32 {
    NOP         :: 0;
    RESTARTREAD :: 1;
    LAST        :: 2;

    CURLIOCMD_NOP         :: NOP;
    CURLIOCMD_RESTARTREAD :: RESTARTREAD;
    CURLIOCMD_LAST        :: LAST;
}

curl_ioctl_callback :: #type (handle: *CURL, cmd: s32, clientp: *void) -> curlioerr #c_call;

curl_malloc_callback :: #type (size: u64) -> *void #c_call;
curl_free_callback :: #type (ptr: *void) -> void #c_call;
curl_realloc_callback :: #type (ptr: *void, size: u64) -> *void #c_call;
curl_strdup_callback :: #type (str: *u8) -> *u8 #c_call;
curl_calloc_callback :: #type (nmemb: u64, size: u64) -> *void #c_call;

curl_infotype :: enum u32 {
    TEXT         :: 0;
    HEADER_IN    :: 1;
    HEADER_OUT   :: 2;
    DATA_IN      :: 3;
    DATA_OUT     :: 4;
    SSL_DATA_IN  :: 5;
    SSL_DATA_OUT :: 6;
    END          :: 7;

    CURLINFO_TEXT         :: TEXT;
    CURLINFO_HEADER_IN    :: HEADER_IN;
    CURLINFO_HEADER_OUT   :: HEADER_OUT;
    CURLINFO_DATA_IN      :: DATA_IN;
    CURLINFO_DATA_OUT     :: DATA_OUT;
    CURLINFO_SSL_DATA_IN  :: SSL_DATA_IN;
    CURLINFO_SSL_DATA_OUT :: SSL_DATA_OUT;
    CURLINFO_END          :: END;
}

curl_debug_callback :: #type (handle: *CURL, type: curl_infotype, data: *u8, size: u64, userptr: *void) -> s32 #c_call;

curl_prereq_callback :: #type (clientp: *void, conn_primary_ip: *u8, conn_local_ip: *u8, conn_primary_port: s32, conn_local_port: s32) -> s32 #c_call;

CURLcode :: enum u32 {
    CURLE_OK                       :: 0;
    CURLE_UNSUPPORTED_PROTOCOL     :: 1;
    CURLE_FAILED_INIT              :: 2;
    CURLE_URL_MALFORMAT            :: 3;
    CURLE_NOT_BUILT_IN             :: 4;

    CURLE_COULDNT_RESOLVE_PROXY    :: 5;
    CURLE_COULDNT_RESOLVE_HOST     :: 6;
    CURLE_COULDNT_CONNECT          :: 7;
    CURLE_WEIRD_SERVER_REPLY       :: 8;
    CURLE_REMOTE_ACCESS_DENIED     :: 9;

    CURLE_FTP_ACCEPT_FAILED        :: 10;

    CURLE_FTP_WEIRD_PASS_REPLY     :: 11;
    CURLE_FTP_ACCEPT_TIMEOUT       :: 12;

    CURLE_FTP_WEIRD_PASV_REPLY     :: 13;
    CURLE_FTP_WEIRD_227_FORMAT     :: 14;
    CURLE_FTP_CANT_GET_HOST        :: 15;
    CURLE_HTTP2                    :: 16;

    CURLE_FTP_COULDNT_SET_TYPE     :: 17;
    CURLE_PARTIAL_FILE             :: 18;
    CURLE_FTP_COULDNT_RETR_FILE    :: 19;
    CURLE_OBSOLETE20               :: 20;
    CURLE_QUOTE_ERROR              :: 21;
    CURLE_HTTP_RETURNED_ERROR      :: 22;
    CURLE_WRITE_ERROR              :: 23;
    CURLE_OBSOLETE24               :: 24;
    CURLE_UPLOAD_FAILED            :: 25;
    CURLE_READ_ERROR               :: 26;
    CURLE_OUT_OF_MEMORY            :: 27;
    CURLE_OPERATION_TIMEDOUT       :: 28;
    CURLE_OBSOLETE29               :: 29;
    CURLE_FTP_PORT_FAILED          :: 30;
    CURLE_FTP_COULDNT_USE_REST     :: 31;
    CURLE_OBSOLETE32               :: 32;
    CURLE_RANGE_ERROR              :: 33;
    CURLE_OBSOLETE34               :: 34;
    CURLE_SSL_CONNECT_ERROR        :: 35;
    CURLE_BAD_DOWNLOAD_RESUME      :: 36;
    CURLE_FILE_COULDNT_READ_FILE   :: 37;
    CURLE_LDAP_CANNOT_BIND         :: 38;
    CURLE_LDAP_SEARCH_FAILED       :: 39;
    CURLE_OBSOLETE40               :: 40;
    CURLE_OBSOLETE41               :: 41;
    CURLE_ABORTED_BY_CALLBACK      :: 42;
    CURLE_BAD_FUNCTION_ARGUMENT    :: 43;
    CURLE_OBSOLETE44               :: 44;
    CURLE_INTERFACE_FAILED         :: 45;
    CURLE_OBSOLETE46               :: 46;
    CURLE_TOO_MANY_REDIRECTS       :: 47;
    CURLE_UNKNOWN_OPTION           :: 48;
    CURLE_SETOPT_OPTION_SYNTAX     :: 49;
    CURLE_OBSOLETE50               :: 50;
    CURLE_OBSOLETE51               :: 51;
    CURLE_GOT_NOTHING              :: 52;
    CURLE_SSL_ENGINE_NOTFOUND      :: 53;
    CURLE_SSL_ENGINE_SETFAILED     :: 54;

    CURLE_SEND_ERROR               :: 55;
    CURLE_RECV_ERROR               :: 56;
    CURLE_OBSOLETE57               :: 57;
    CURLE_SSL_CERTPROBLEM          :: 58;
    CURLE_SSL_CIPHER               :: 59;
    CURLE_PEER_FAILED_VERIFICATION :: 60;

    CURLE_BAD_CONTENT_ENCODING     :: 61;
    CURLE_OBSOLETE62               :: 62;
    CURLE_FILESIZE_EXCEEDED        :: 63;
    CURLE_USE_SSL_FAILED           :: 64;
    CURLE_SEND_FAIL_REWIND         :: 65;

    CURLE_SSL_ENGINE_INITFAILED    :: 66;
    CURLE_LOGIN_DENIED             :: 67;

    CURLE_TFTP_NOTFOUND            :: 68;
    CURLE_TFTP_PERM                :: 69;
    CURLE_REMOTE_DISK_FULL         :: 70;
    CURLE_TFTP_ILLEGAL             :: 71;
    CURLE_TFTP_UNKNOWNID           :: 72;
    CURLE_REMOTE_FILE_EXISTS       :: 73;
    CURLE_TFTP_NOSUCHUSER          :: 74;
    CURLE_OBSOLETE75               :: 75;
    CURLE_OBSOLETE76               :: 76;
    CURLE_SSL_CACERT_BADFILE       :: 77;

    CURLE_REMOTE_FILE_NOT_FOUND    :: 78;
    CURLE_SSH                      :: 79;

    CURLE_SSL_SHUTDOWN_FAILED      :: 80;

    CURLE_AGAIN                    :: 81;

    CURLE_SSL_CRL_BADFILE          :: 82;

    CURLE_SSL_ISSUER_ERROR         :: 83;

    CURLE_FTP_PRET_FAILED          :: 84;
    CURLE_RTSP_CSEQ_ERROR          :: 85;
    CURLE_RTSP_SESSION_ERROR       :: 86;
    CURLE_FTP_BAD_FILE_LIST        :: 87;
    CURLE_CHUNK_FAILED             :: 88;
    CURLE_NO_CONNECTION_AVAILABLE  :: 89;

    CURLE_SSL_PINNEDPUBKEYNOTMATCH :: 90;

    CURLE_SSL_INVALIDCERTSTATUS    :: 91;
    CURLE_HTTP2_STREAM             :: 92;

    CURLE_RECURSIVE_API_CALL       :: 93;

    CURLE_AUTH_ERROR               :: 94;

    CURLE_HTTP3                    :: 95;
    CURLE_QUIC_CONNECT_ERROR       :: 96;
    CURLE_PROXY                    :: 97;
    CURLE_SSL_CLIENTCERT           :: 98;
    CURLE_UNRECOVERABLE_POLL       :: 99;
    CURLE_TOO_LARGE                :: 100;
    CURLE_ECH_REQUIRED             :: 101;
    CURL_LAST                      :: 102;

    OK :: CURLE_OK;
    UNSUPPORTED_PROTOCOL :: CURLE_UNSUPPORTED_PROTOCOL;
    FAILED_INIT :: CURLE_FAILED_INIT;
    URL_MALFORMAT :: CURLE_URL_MALFORMAT;
    NOT_BUILT_IN :: CURLE_NOT_BUILT_IN;
    COULDNT_RESOLVE_PROXY :: CURLE_COULDNT_RESOLVE_PROXY;
    COULDNT_RESOLVE_HOST :: CURLE_COULDNT_RESOLVE_HOST;
    COULDNT_CONNECT :: CURLE_COULDNT_CONNECT;
    WEIRD_SERVER_REPLY :: CURLE_WEIRD_SERVER_REPLY;
    REMOTE_ACCESS_DENIED :: CURLE_REMOTE_ACCESS_DENIED;
    FTP_ACCEPT_FAILED :: CURLE_FTP_ACCEPT_FAILED;
    FTP_WEIRD_PASS_REPLY :: CURLE_FTP_WEIRD_PASS_REPLY;
    FTP_ACCEPT_TIMEOUT :: CURLE_FTP_ACCEPT_TIMEOUT;
    FTP_WEIRD_PASV_REPLY :: CURLE_FTP_WEIRD_PASV_REPLY;
    FTP_WEIRD_227_FORMAT :: CURLE_FTP_WEIRD_227_FORMAT;
    FTP_CANT_GET_HOST :: CURLE_FTP_CANT_GET_HOST;
    HTTP2 :: CURLE_HTTP2;
    FTP_COULDNT_SET_TYPE :: CURLE_FTP_COULDNT_SET_TYPE;
    PARTIAL_FILE :: CURLE_PARTIAL_FILE;
    FTP_COULDNT_RETR_FILE :: CURLE_FTP_COULDNT_RETR_FILE;
    OBSOLETE20 :: CURLE_OBSOLETE20;
    QUOTE_ERROR :: CURLE_QUOTE_ERROR;
    HTTP_RETURNED_ERROR :: CURLE_HTTP_RETURNED_ERROR;
    WRITE_ERROR :: CURLE_WRITE_ERROR;
    OBSOLETE24 :: CURLE_OBSOLETE24;
    UPLOAD_FAILED :: CURLE_UPLOAD_FAILED;
    READ_ERROR :: CURLE_READ_ERROR;
    OUT_OF_MEMORY :: CURLE_OUT_OF_MEMORY;
    OPERATION_TIMEDOUT :: CURLE_OPERATION_TIMEDOUT;
    OBSOLETE29 :: CURLE_OBSOLETE29;
    FTP_PORT_FAILED :: CURLE_FTP_PORT_FAILED;
    FTP_COULDNT_USE_REST :: CURLE_FTP_COULDNT_USE_REST;
    OBSOLETE32 :: CURLE_OBSOLETE32;
    RANGE_ERROR :: CURLE_RANGE_ERROR;
    OBSOLETE34 :: CURLE_OBSOLETE34;
    SSL_CONNECT_ERROR :: CURLE_SSL_CONNECT_ERROR;
    BAD_DOWNLOAD_RESUME :: CURLE_BAD_DOWNLOAD_RESUME;
    FILE_COULDNT_READ_FILE :: CURLE_FILE_COULDNT_READ_FILE;
    LDAP_CANNOT_BIND :: CURLE_LDAP_CANNOT_BIND;
    LDAP_SEARCH_FAILED :: CURLE_LDAP_SEARCH_FAILED;
    OBSOLETE40 :: CURLE_OBSOLETE40;
    OBSOLETE41 :: CURLE_OBSOLETE41;
    ABORTED_BY_CALLBACK :: CURLE_ABORTED_BY_CALLBACK;
    BAD_FUNCTION_ARGUMENT :: CURLE_BAD_FUNCTION_ARGUMENT;
    OBSOLETE44 :: CURLE_OBSOLETE44;
    INTERFACE_FAILED :: CURLE_INTERFACE_FAILED;
    OBSOLETE46 :: CURLE_OBSOLETE46;
    TOO_MANY_REDIRECTS :: CURLE_TOO_MANY_REDIRECTS;
    UNKNOWN_OPTION :: CURLE_UNKNOWN_OPTION;
    SETOPT_OPTION_SYNTAX :: CURLE_SETOPT_OPTION_SYNTAX;
    OBSOLETE50 :: CURLE_OBSOLETE50;
    OBSOLETE51 :: CURLE_OBSOLETE51;
    GOT_NOTHING :: CURLE_GOT_NOTHING;
    SSL_ENGINE_NOTFOUND :: CURLE_SSL_ENGINE_NOTFOUND;
    SSL_ENGINE_SETFAILED :: CURLE_SSL_ENGINE_SETFAILED;
    SEND_ERROR :: CURLE_SEND_ERROR;
    RECV_ERROR :: CURLE_RECV_ERROR;
    OBSOLETE57 :: CURLE_OBSOLETE57;
    SSL_CERTPROBLEM :: CURLE_SSL_CERTPROBLEM;
    SSL_CIPHER :: CURLE_SSL_CIPHER;
    PEER_FAILED_VERIFICATION :: CURLE_PEER_FAILED_VERIFICATION;
    BAD_CONTENT_ENCODING :: CURLE_BAD_CONTENT_ENCODING;
    OBSOLETE62 :: CURLE_OBSOLETE62;
    FILESIZE_EXCEEDED :: CURLE_FILESIZE_EXCEEDED;
    USE_SSL_FAILED :: CURLE_USE_SSL_FAILED;
    SEND_FAIL_REWIND :: CURLE_SEND_FAIL_REWIND;
    SSL_ENGINE_INITFAILED :: CURLE_SSL_ENGINE_INITFAILED;
    LOGIN_DENIED :: CURLE_LOGIN_DENIED;
    TFTP_NOTFOUND :: CURLE_TFTP_NOTFOUND;
    TFTP_PERM :: CURLE_TFTP_PERM;
    REMOTE_DISK_FULL :: CURLE_REMOTE_DISK_FULL;
    TFTP_ILLEGAL :: CURLE_TFTP_ILLEGAL;
    TFTP_UNKNOWNID :: CURLE_TFTP_UNKNOWNID;
    REMOTE_FILE_EXISTS :: CURLE_REMOTE_FILE_EXISTS;
    TFTP_NOSUCHUSER :: CURLE_TFTP_NOSUCHUSER;
    OBSOLETE75 :: CURLE_OBSOLETE75;
    OBSOLETE76 :: CURLE_OBSOLETE76;
    SSL_CACERT_BADFILE :: CURLE_SSL_CACERT_BADFILE;
    REMOTE_FILE_NOT_FOUND :: CURLE_REMOTE_FILE_NOT_FOUND;
    SSH :: CURLE_SSH;
    SSL_SHUTDOWN_FAILED :: CURLE_SSL_SHUTDOWN_FAILED;
    AGAIN :: CURLE_AGAIN;
    SSL_CRL_BADFILE :: CURLE_SSL_CRL_BADFILE;
    SSL_ISSUER_ERROR :: CURLE_SSL_ISSUER_ERROR;
    FTP_PRET_FAILED :: CURLE_FTP_PRET_FAILED;
    RTSP_CSEQ_ERROR :: CURLE_RTSP_CSEQ_ERROR;
    RTSP_SESSION_ERROR :: CURLE_RTSP_SESSION_ERROR;
    FTP_BAD_FILE_LIST :: CURLE_FTP_BAD_FILE_LIST;
    CHUNK_FAILED :: CURLE_CHUNK_FAILED;
    NO_CONNECTION_AVAILABLE :: CURLE_NO_CONNECTION_AVAILABLE;
    SSL_PINNEDPUBKEYNOTMATCH :: CURLE_SSL_PINNEDPUBKEYNOTMATCH;
    SSL_INVALIDCERTSTATUS :: CURLE_SSL_INVALIDCERTSTATUS;
    HTTP2_STREAM :: CURLE_HTTP2_STREAM;
    RECURSIVE_API_CALL :: CURLE_RECURSIVE_API_CALL;
    AUTH_ERROR :: CURLE_AUTH_ERROR;
    HTTP3 :: CURLE_HTTP3;
    QUIC_CONNECT_ERROR :: CURLE_QUIC_CONNECT_ERROR;
    PROXY :: CURLE_PROXY;
    SSL_CLIENTCERT :: CURLE_SSL_CLIENTCERT;
    UNRECOVERABLE_POLL :: CURLE_UNRECOVERABLE_POLL;
    TOO_LARGE :: CURLE_TOO_LARGE;
    ECH_REQUIRED :: CURLE_ECH_REQUIRED;
    LAST :: CURL_LAST;
}

CURLproxycode :: enum u32 {
    OK                               :: 0;
    BAD_ADDRESS_TYPE                 :: 1;
    BAD_VERSION                      :: 2;
    CLOSED                           :: 3;
    GSSAPI                           :: 4;
    GSSAPI_PERMSG                    :: 5;
    GSSAPI_PROTECTION                :: 6;
    IDENTD                           :: 7;
    IDENTD_DIFFER                    :: 8;
    LONG_HOSTNAME                    :: 9;
    LONG_PASSWD                      :: 10;
    LONG_USER                        :: 11;
    NO_AUTH                          :: 12;
    RECV_ADDRESS                     :: 13;
    RECV_AUTH                        :: 14;
    RECV_CONNECT                     :: 15;
    RECV_REQACK                      :: 16;
    REPLY_ADDRESS_TYPE_NOT_SUPPORTED :: 17;
    REPLY_COMMAND_NOT_SUPPORTED      :: 18;
    REPLY_CONNECTION_REFUSED         :: 19;
    REPLY_GENERAL_SERVER_FAILURE     :: 20;
    REPLY_HOST_UNREACHABLE           :: 21;
    REPLY_NETWORK_UNREACHABLE        :: 22;
    REPLY_NOT_ALLOWED                :: 23;
    REPLY_TTL_EXPIRED                :: 24;
    REPLY_UNASSIGNED                 :: 25;
    REQUEST_FAILED                   :: 26;
    RESOLVE_HOST                     :: 27;
    SEND_AUTH                        :: 28;
    SEND_CONNECT                     :: 29;
    SEND_REQUEST                     :: 30;
    UNKNOWN_FAIL                     :: 31;
    UNKNOWN_MODE                     :: 32;
    USER_REJECTED                    :: 33;
    LAST                             :: 34;

    CURLPX_OK                               :: OK;
    CURLPX_BAD_ADDRESS_TYPE                 :: BAD_ADDRESS_TYPE;
    CURLPX_BAD_VERSION                      :: BAD_VERSION;
    CURLPX_CLOSED                           :: CLOSED;
    CURLPX_GSSAPI                           :: GSSAPI;
    CURLPX_GSSAPI_PERMSG                    :: GSSAPI_PERMSG;
    CURLPX_GSSAPI_PROTECTION                :: GSSAPI_PROTECTION;
    CURLPX_IDENTD                           :: IDENTD;
    CURLPX_IDENTD_DIFFER                    :: IDENTD_DIFFER;
    CURLPX_LONG_HOSTNAME                    :: LONG_HOSTNAME;
    CURLPX_LONG_PASSWD                      :: LONG_PASSWD;
    CURLPX_LONG_USER                        :: LONG_USER;
    CURLPX_NO_AUTH                          :: NO_AUTH;
    CURLPX_RECV_ADDRESS                     :: RECV_ADDRESS;
    CURLPX_RECV_AUTH                        :: RECV_AUTH;
    CURLPX_RECV_CONNECT                     :: RECV_CONNECT;
    CURLPX_RECV_REQACK                      :: RECV_REQACK;
    CURLPX_REPLY_ADDRESS_TYPE_NOT_SUPPORTED :: REPLY_ADDRESS_TYPE_NOT_SUPPORTED;
    CURLPX_REPLY_COMMAND_NOT_SUPPORTED      :: REPLY_COMMAND_NOT_SUPPORTED;
    CURLPX_REPLY_CONNECTION_REFUSED         :: REPLY_CONNECTION_REFUSED;
    CURLPX_REPLY_GENERAL_SERVER_FAILURE     :: REPLY_GENERAL_SERVER_FAILURE;
    CURLPX_REPLY_HOST_UNREACHABLE           :: REPLY_HOST_UNREACHABLE;
    CURLPX_REPLY_NETWORK_UNREACHABLE        :: REPLY_NETWORK_UNREACHABLE;
    CURLPX_REPLY_NOT_ALLOWED                :: REPLY_NOT_ALLOWED;
    CURLPX_REPLY_TTL_EXPIRED                :: REPLY_TTL_EXPIRED;
    CURLPX_REPLY_UNASSIGNED                 :: REPLY_UNASSIGNED;
    CURLPX_REQUEST_FAILED                   :: REQUEST_FAILED;
    CURLPX_RESOLVE_HOST                     :: RESOLVE_HOST;
    CURLPX_SEND_AUTH                        :: SEND_AUTH;
    CURLPX_SEND_CONNECT                     :: SEND_CONNECT;
    CURLPX_SEND_REQUEST                     :: SEND_REQUEST;
    CURLPX_UNKNOWN_FAIL                     :: UNKNOWN_FAIL;
    CURLPX_UNKNOWN_MODE                     :: UNKNOWN_MODE;
    CURLPX_USER_REJECTED                    :: USER_REJECTED;
    CURLPX_LAST                             :: LAST;
}

curl_conv_callback :: #type (buffer: *u8, length: u64) -> CURLcode #c_call;

curl_ssl_ctx_callback :: #type (curl: *CURL, ssl_ctx: *void, userptr: *void) -> CURLcode #c_call;

curl_proxytype :: enum u32 {
    CURLPROXY_LAST :: 9;
}

curl_khtype :: enum u32 {
    UNKNOWN :: 0;
    RSA1    :: 1;
    RSA     :: 2;
    DSS     :: 3;
    ECDSA   :: 4;
    ED25519 :: 5;

    CURLKHTYPE_UNKNOWN :: UNKNOWN;
    CURLKHTYPE_RSA1    :: RSA1;
    CURLKHTYPE_RSA     :: RSA;
    CURLKHTYPE_DSS     :: DSS;
    CURLKHTYPE_ECDSA   :: ECDSA;
    CURLKHTYPE_ED25519 :: ED25519;
}

curl_khkey :: struct {
    key:     *u8;

    len:     u64;
    keytype: curl_khtype;

    #scope_module
    _:       [0] u8 #align 8; // Force curl_khkey alignment to match the C/C++ equivalent
    #scope_export
}

curl_khstat :: enum u32 {
    FINE_ADD_TO_FILE :: 0;
    FINE             :: 1;
    REJECT           :: 2;
    DEFER            :: 3;

    FINE_REPLACE     :: 4;
    LAST             :: 5;

    CURLKHSTAT_FINE_ADD_TO_FILE :: FINE_ADD_TO_FILE;
    CURLKHSTAT_FINE             :: FINE;
    CURLKHSTAT_REJECT           :: REJECT;
    CURLKHSTAT_DEFER            :: DEFER;

    CURLKHSTAT_FINE_REPLACE     :: FINE_REPLACE;
    CURLKHSTAT_LAST             :: LAST;
}

curl_khmatch :: enum u32 {
    OK       :: 0;
    MISMATCH :: 1;
    MISSING  :: 2;
    LAST     :: 3;

    CURLKHMATCH_OK       :: OK;
    CURLKHMATCH_MISMATCH :: MISMATCH;
    CURLKHMATCH_MISSING  :: MISSING;
    CURLKHMATCH_LAST     :: LAST;
}

curl_sshkeycallback :: #type (easy: *CURL, knownkey: *curl_khkey, foundkey: *curl_khkey, unknown0: curl_khmatch, clientp: *void) -> s32 #c_call;

curl_sshhostkeycallback :: #type (clientp: *void, keytype: s32, key: *u8, keylen: u64) -> s32 #c_call;

curl_usessl :: enum u32 {
    CURLUSESSL_LAST :: 4;
}

curl_ftpccc :: enum u32 {
    CURLFTPSSL_CCC_LAST :: 3;
}

curl_ftpauth :: enum u32 {
    CURLFTPAUTH_LAST :: 3;
}

curl_ftpcreatedir :: enum u32 {
    CURLFTP_CREATE_DIR_LAST :: 3;
}

curl_ftpmethod :: enum u32 {
    CURLFTPMETHOD_LAST :: 4;
}

curl_hstsentry :: struct {
    name:    *u8;
    namelen: u64;
    #scope_module
    __bindings_generator_bit_byte_0: u8;
    #scope_export
    expire:  [18] u8;

    #scope_module
    _:       [0] u8 #align 8; // Force curl_hstsentry alignment to match the C/C++ equivalent
    #scope_export
}

set_includeSubDomains :: (fields: *curl_hstsentry, value: bool) {
    if value fields.__bindings_generator_bit_byte_0 |= cast(u8)(1 << 0);
    else     fields.__bindings_generator_bit_byte_0 &= ~cast(u8)(1 << 0);
}
get_includeSubDomains :: (fields: curl_hstsentry) -> bool {
    return (fields.__bindings_generator_bit_byte_0 & (1 << 0)) != 0;
}

curl_index :: struct {
    index: u64;
    total: u64;
}

CURLSTScode :: enum u32 {
    OK   :: 0;
    DONE :: 1;
    FAIL :: 2;

    CURLSTS_OK   :: OK;
    CURLSTS_DONE :: DONE;
    CURLSTS_FAIL :: FAIL;
}

curl_hstsread_callback :: #type (easy: *CURL, e: *curl_hstsentry, userp: *void) -> CURLSTScode #c_call;
curl_hstswrite_callback :: #type (easy: *CURL, e: *curl_hstsentry, i: *curl_index, userp: *void) -> CURLSTScode #c_call;

CURLoption :: enum u32 {
    WRITEDATA                  :: 10001;

    URL                        :: 10002;

    PORT                       :: 3;

    PROXY                      :: 10004;

    USERPWD                    :: 10005;

    PROXYUSERPWD               :: 10006;

    RANGE                      :: 10007;

    READDATA                   :: 10009;

    ERRORBUFFER                :: 10010;

    WRITEFUNCTION              :: 20011;

    READFUNCTION               :: 20012;

    TIMEOUT                    :: 13;

    INFILESIZE                 :: 14;

    POSTFIELDS                 :: 10015;

    REFERER                    :: 10016;

    FTPPORT                    :: 10017;

    USERAGENT                  :: 10018;

    LOW_SPEED_LIMIT            :: 19;

    LOW_SPEED_TIME             :: 20;

    RESUME_FROM                :: 21;

    COOKIE                     :: 10022;

    HTTPHEADER                 :: 10023;

    HTTPPOST                   :: 10024;

    SSLCERT                    :: 10025;

    KEYPASSWD                  :: 10026;

    CRLF                       :: 27;

    QUOTE                      :: 10028;

    HEADERDATA                 :: 10029;

    COOKIEFILE                 :: 10031;

    SSLVERSION                 :: 32;

    TIMECONDITION              :: 33;

    TIMEVALUE                  :: 34;

    CUSTOMREQUEST              :: 10036;

    STDERR                     :: 10037;

    POSTQUOTE                  :: 10039;

    VERBOSE                    :: 41;

    HEADER                     :: 42;

    NOPROGRESS                 :: 43;

    NOBODY                     :: 44;

    FAILONERROR                :: 45;

    UPLOAD                     :: 46;

    POST                       :: 47;

    DIRLISTONLY                :: 48;

    APPEND                     :: 50;

    NETRC                      :: 51;

    FOLLOWLOCATION             :: 52;

    TRANSFERTEXT               :: 53;

    PUT                        :: 54;

    PROGRESSFUNCTION           :: 20056;

    XFERINFODATA               :: 10057;

    AUTOREFERER                :: 58;

    PROXYPORT                  :: 59;

    POSTFIELDSIZE              :: 60;

    HTTPPROXYTUNNEL            :: 61;

    INTERFACE                  :: 10062;

    KRBLEVEL                   :: 10063;

    SSL_VERIFYPEER             :: 64;

    CAINFO                     :: 10065;

    MAXREDIRS                  :: 68;

    FILETIME                   :: 69;

    TELNETOPTIONS              :: 10070;

    MAXCONNECTS                :: 71;

    FRESH_CONNECT              :: 74;

    FORBID_REUSE               :: 75;

    RANDOM_FILE                :: 10076;

    EGDSOCKET                  :: 10077;

    CONNECTTIMEOUT             :: 78;

    HEADERFUNCTION             :: 20079;

    HTTPGET                    :: 80;

    SSL_VERIFYHOST             :: 81;

    COOKIEJAR                  :: 10082;

    SSL_CIPHER_LIST            :: 10083;

    HTTP_VERSION               :: 84;

    FTP_USE_EPSV               :: 85;

    SSLCERTTYPE                :: 10086;

    SSLKEY                     :: 10087;

    SSLKEYTYPE                 :: 10088;

    SSLENGINE                  :: 10089;

    SSLENGINE_DEFAULT          :: 90;

    DNS_USE_GLOBAL_CACHE       :: 91;

    DNS_CACHE_TIMEOUT          :: 92;

    PREQUOTE                   :: 10093;

    DEBUGFUNCTION              :: 20094;

    DEBUGDATA                  :: 10095;

    COOKIESESSION              :: 96;

    CAPATH                     :: 10097;

    BUFFERSIZE                 :: 98;

    NOSIGNAL                   :: 99;

    SHARE                      :: 10100;

    PROXYTYPE                  :: 101;

    ACCEPT_ENCODING            :: 10102;

    PRIVATE                    :: 10103;

    HTTP200ALIASES             :: 10104;

    UNRESTRICTED_AUTH          :: 105;

    FTP_USE_EPRT               :: 106;

    HTTPAUTH                   :: 107;

    SSL_CTX_FUNCTION           :: 20108;

    SSL_CTX_DATA               :: 10109;

    FTP_CREATE_MISSING_DIRS    :: 110;

    PROXYAUTH                  :: 111;

    SERVER_RESPONSE_TIMEOUT    :: 112;

    IPRESOLVE                  :: 113;

    MAXFILESIZE                :: 114;

    INFILESIZE_LARGE           :: 30115;

    RESUME_FROM_LARGE          :: 30116;

    MAXFILESIZE_LARGE          :: 30117;

    NETRC_FILE                 :: 10118;

    USE_SSL                    :: 119;

    POSTFIELDSIZE_LARGE        :: 30120;

    TCP_NODELAY                :: 121;

    FTPSSLAUTH                 :: 129;

    IOCTLFUNCTION              :: 20130;
    IOCTLDATA                  :: 10131;

    FTP_ACCOUNT                :: 10134;

    COOKIELIST                 :: 10135;

    IGNORE_CONTENT_LENGTH      :: 136;

    FTP_SKIP_PASV_IP           :: 137;

    FTP_FILEMETHOD             :: 138;

    LOCALPORT                  :: 139;

    LOCALPORTRANGE             :: 140;

    CONNECT_ONLY               :: 141;

    CONV_FROM_NETWORK_FUNCTION :: 20142;

    CONV_TO_NETWORK_FUNCTION   :: 20143;

    CONV_FROM_UTF8_FUNCTION    :: 20144;

    MAX_SEND_SPEED_LARGE       :: 30145;
    MAX_RECV_SPEED_LARGE       :: 30146;

    FTP_ALTERNATIVE_TO_USER    :: 10147;

    SOCKOPTFUNCTION            :: 20148;
    SOCKOPTDATA                :: 10149;

    SSL_SESSIONID_CACHE        :: 150;

    SSH_AUTH_TYPES             :: 151;

    SSH_PUBLIC_KEYFILE         :: 10152;
    SSH_PRIVATE_KEYFILE        :: 10153;

    FTP_SSL_CCC                :: 154;

    TIMEOUT_MS                 :: 155;
    CONNECTTIMEOUT_MS          :: 156;

    HTTP_TRANSFER_DECODING     :: 157;
    HTTP_CONTENT_DECODING      :: 158;

    NEW_FILE_PERMS             :: 159;
    NEW_DIRECTORY_PERMS        :: 160;

    POSTREDIR                  :: 161;

    SSH_HOST_PUBLIC_KEY_MD5    :: 10162;

    OPENSOCKETFUNCTION         :: 20163;
    OPENSOCKETDATA             :: 10164;

    COPYPOSTFIELDS             :: 10165;

    PROXY_TRANSFER_MODE        :: 166;

    SEEKFUNCTION               :: 20167;
    SEEKDATA                   :: 10168;

    CRLFILE                    :: 10169;

    ISSUERCERT                 :: 10170;

    ADDRESS_SCOPE              :: 171;

    CERTINFO                   :: 172;

    USERNAME                   :: 10173;
    PASSWORD                   :: 10174;

    PROXYUSERNAME              :: 10175;
    PROXYPASSWORD              :: 10176;

    NOPROXY                    :: 10177;

    TFTP_BLKSIZE               :: 178;

    SOCKS5_GSSAPI_SERVICE      :: 10179;

    SOCKS5_GSSAPI_NEC          :: 180;

    PROTOCOLS                  :: 181;

    REDIR_PROTOCOLS            :: 182;

    SSH_KNOWNHOSTS             :: 10183;

    SSH_KEYFUNCTION            :: 20184;

    SSH_KEYDATA                :: 10185;

    MAIL_FROM                  :: 10186;

    MAIL_RCPT                  :: 10187;

    FTP_USE_PRET               :: 188;

    RTSP_REQUEST               :: 189;

    RTSP_SESSION_ID            :: 10190;

    RTSP_STREAM_URI            :: 10191;

    RTSP_TRANSPORT             :: 10192;

    RTSP_CLIENT_CSEQ           :: 193;

    RTSP_SERVER_CSEQ           :: 194;

    INTERLEAVEDATA             :: 10195;

    INTERLEAVEFUNCTION         :: 20196;

    WILDCARDMATCH              :: 197;

    CHUNK_BGN_FUNCTION         :: 20198;

    CHUNK_END_FUNCTION         :: 20199;

    FNMATCH_FUNCTION           :: 20200;

    CHUNK_DATA                 :: 10201;

    FNMATCH_DATA               :: 10202;

    RESOLVE                    :: 10203;

    TLSAUTH_USERNAME           :: 10204;

    TLSAUTH_PASSWORD           :: 10205;

    TLSAUTH_TYPE               :: 10206;

    TRANSFER_ENCODING          :: 207;

    CLOSESOCKETFUNCTION        :: 20208;
    CLOSESOCKETDATA            :: 10209;

    GSSAPI_DELEGATION          :: 210;

    DNS_SERVERS                :: 10211;

    ACCEPTTIMEOUT_MS           :: 212;

    TCP_KEEPALIVE              :: 213;

    TCP_KEEPIDLE               :: 214;
    TCP_KEEPINTVL              :: 215;

    SSL_OPTIONS                :: 216;

    MAIL_AUTH                  :: 10217;

    SASL_IR                    :: 218;

    XFERINFOFUNCTION           :: 20219;

    XOAUTH2_BEARER             :: 10220;

    DNS_INTERFACE              :: 10221;

    DNS_LOCAL_IP4              :: 10222;

    DNS_LOCAL_IP6              :: 10223;

    LOGIN_OPTIONS              :: 10224;

    SSL_ENABLE_NPN             :: 225;

    SSL_ENABLE_ALPN            :: 226;

    EXPECT_100_TIMEOUT_MS      :: 227;

    PROXYHEADER                :: 10228;

    HEADEROPT                  :: 229;

    PINNEDPUBLICKEY            :: 10230;

    UNIX_SOCKET_PATH           :: 10231;

    SSL_VERIFYSTATUS           :: 232;

    SSL_FALSESTART             :: 233;

    PATH_AS_IS                 :: 234;

    PROXY_SERVICE_NAME         :: 10235;

    SERVICE_NAME               :: 10236;

    PIPEWAIT                   :: 237;

    DEFAULT_PROTOCOL           :: 10238;

    STREAM_WEIGHT              :: 239;

    STREAM_DEPENDS             :: 10240;

    STREAM_DEPENDS_E           :: 10241;

    TFTP_NO_OPTIONS            :: 242;

    CONNECT_TO                 :: 10243;

    TCP_FASTOPEN               :: 244;

    KEEP_SENDING_ON_ERROR      :: 245;

    PROXY_CAINFO               :: 10246;

    PROXY_CAPATH               :: 10247;

    PROXY_SSL_VERIFYPEER       :: 248;

    PROXY_SSL_VERIFYHOST       :: 249;

    PROXY_SSLVERSION           :: 250;

    PROXY_TLSAUTH_USERNAME     :: 10251;

    PROXY_TLSAUTH_PASSWORD     :: 10252;

    PROXY_TLSAUTH_TYPE         :: 10253;

    PROXY_SSLCERT              :: 10254;

    PROXY_SSLCERTTYPE          :: 10255;

    PROXY_SSLKEY               :: 10256;

    PROXY_SSLKEYTYPE           :: 10257;

    PROXY_KEYPASSWD            :: 10258;

    PROXY_SSL_CIPHER_LIST      :: 10259;

    PROXY_CRLFILE              :: 10260;

    PROXY_SSL_OPTIONS          :: 261;

    PRE_PROXY                  :: 10262;

    PROXY_PINNEDPUBLICKEY      :: 10263;

    ABSTRACT_UNIX_SOCKET       :: 10264;

    SUPPRESS_CONNECT_HEADERS   :: 265;

    REQUEST_TARGET             :: 10266;

    SOCKS5_AUTH                :: 267;

    SSH_COMPRESSION            :: 268;

    MIMEPOST                   :: 10269;

    TIMEVALUE_LARGE            :: 30270;

    HAPPY_EYEBALLS_TIMEOUT_MS  :: 271;

    RESOLVER_START_FUNCTION    :: 20272;

    RESOLVER_START_DATA        :: 10273;

    HAPROXYPROTOCOL            :: 274;

    DNS_SHUFFLE_ADDRESSES      :: 275;

    TLS13_CIPHERS              :: 10276;
    PROXY_TLS13_CIPHERS        :: 10277;

    DISALLOW_USERNAME_IN_URL   :: 278;

    DOH_URL                    :: 10279;

    UPLOAD_BUFFERSIZE          :: 280;

    UPKEEP_INTERVAL_MS         :: 281;

    CURLU                      :: 10282;

    TRAILERFUNCTION            :: 20283;

    TRAILERDATA                :: 10284;

    HTTP09_ALLOWED             :: 285;

    ALTSVC_CTRL                :: 286;

    ALTSVC                     :: 10287;

    MAXAGE_CONN                :: 288;

    SASL_AUTHZID               :: 10289;

    MAIL_RCPT_ALLOWFAILS       :: 290;

    SSLCERT_BLOB               :: 40291;
    SSLKEY_BLOB                :: 40292;
    PROXY_SSLCERT_BLOB         :: 40293;
    PROXY_SSLKEY_BLOB          :: 40294;
    ISSUERCERT_BLOB            :: 40295;

    PROXY_ISSUERCERT           :: 10296;
    PROXY_ISSUERCERT_BLOB      :: 40297;

    SSL_EC_CURVES              :: 10298;

    HSTS_CTRL                  :: 299;

    HSTS                       :: 10300;

    HSTSREADFUNCTION           :: 20301;
    HSTSREADDATA               :: 10302;

    HSTSWRITEFUNCTION          :: 20303;
    HSTSWRITEDATA              :: 10304;

    AWS_SIGV4                  :: 10305;

    DOH_SSL_VERIFYPEER         :: 306;

    DOH_SSL_VERIFYHOST         :: 307;

    DOH_SSL_VERIFYSTATUS       :: 308;

    CAINFO_BLOB                :: 40309;

    PROXY_CAINFO_BLOB          :: 40310;

    SSH_HOST_PUBLIC_KEY_SHA256 :: 10311;

    PREREQFUNCTION             :: 20312;

    PREREQDATA                 :: 10313;

    MAXLIFETIME_CONN           :: 314;

    MIME_OPTIONS               :: 315;

    SSH_HOSTKEYFUNCTION        :: 20316;

    SSH_HOSTKEYDATA            :: 10317;

    PROTOCOLS_STR              :: 10318;

    REDIR_PROTOCOLS_STR        :: 10319;

    WS_OPTIONS                 :: 320;

    CA_CACHE_TIMEOUT           :: 321;

    QUICK_EXIT                 :: 322;

    HAPROXY_CLIENT_IP          :: 10323;

    SERVER_RESPONSE_TIMEOUT_MS :: 324;

    ECH                        :: 10325;

    TCP_KEEPCNT                :: 326;

    UPLOAD_FLAGS               :: 327;

    SSL_SIGNATURE_ALGORITHMS   :: 10328;

    HTTPSIG_ALGORITHM          :: 329;

    HTTPSIG_KEY                :: 10330;

    HTTPSIG_KEYID              :: 10331;

    HTTPSIG_HEADERS            :: 10332;

    LASTENTRY                  :: 10333;

    CURLOPT_WRITEDATA                  :: WRITEDATA;

    CURLOPT_URL                        :: URL;

    CURLOPT_PORT                       :: PORT;

    CURLOPT_PROXY                      :: PROXY;

    CURLOPT_USERPWD                    :: USERPWD;

    CURLOPT_PROXYUSERPWD               :: PROXYUSERPWD;

    CURLOPT_RANGE                      :: RANGE;

    CURLOPT_READDATA                   :: READDATA;

    CURLOPT_ERRORBUFFER                :: ERRORBUFFER;

    CURLOPT_WRITEFUNCTION              :: WRITEFUNCTION;

    CURLOPT_READFUNCTION               :: READFUNCTION;

    CURLOPT_TIMEOUT                    :: TIMEOUT;

    CURLOPT_INFILESIZE                 :: INFILESIZE;

    CURLOPT_POSTFIELDS                 :: POSTFIELDS;

    CURLOPT_REFERER                    :: REFERER;

    CURLOPT_FTPPORT                    :: FTPPORT;

    CURLOPT_USERAGENT                  :: USERAGENT;

    CURLOPT_LOW_SPEED_LIMIT            :: LOW_SPEED_LIMIT;

    CURLOPT_LOW_SPEED_TIME             :: LOW_SPEED_TIME;

    CURLOPT_RESUME_FROM                :: RESUME_FROM;

    CURLOPT_COOKIE                     :: COOKIE;

    CURLOPT_HTTPHEADER                 :: HTTPHEADER;

    CURLOPT_HTTPPOST                   :: HTTPPOST;

    CURLOPT_SSLCERT                    :: SSLCERT;

    CURLOPT_KEYPASSWD                  :: KEYPASSWD;

    CURLOPT_CRLF                       :: CRLF;

    CURLOPT_QUOTE                      :: QUOTE;

    CURLOPT_HEADERDATA                 :: HEADERDATA;

    CURLOPT_COOKIEFILE                 :: COOKIEFILE;

    CURLOPT_SSLVERSION                 :: SSLVERSION;

    CURLOPT_TIMECONDITION              :: TIMECONDITION;

    CURLOPT_TIMEVALUE                  :: TIMEVALUE;

    CURLOPT_CUSTOMREQUEST              :: CUSTOMREQUEST;

    CURLOPT_STDERR                     :: STDERR;

    CURLOPT_POSTQUOTE                  :: POSTQUOTE;

    CURLOPT_VERBOSE                    :: VERBOSE;

    CURLOPT_HEADER                     :: HEADER;

    CURLOPT_NOPROGRESS                 :: NOPROGRESS;

    CURLOPT_NOBODY                     :: NOBODY;

    CURLOPT_FAILONERROR                :: FAILONERROR;

    CURLOPT_UPLOAD                     :: UPLOAD;

    CURLOPT_POST                       :: POST;

    CURLOPT_DIRLISTONLY                :: DIRLISTONLY;

    CURLOPT_APPEND                     :: APPEND;

    CURLOPT_NETRC                      :: NETRC;

    CURLOPT_FOLLOWLOCATION             :: FOLLOWLOCATION;

    CURLOPT_TRANSFERTEXT               :: TRANSFERTEXT;

    CURLOPT_PUT                        :: PUT;

    CURLOPT_PROGRESSFUNCTION           :: PROGRESSFUNCTION;

    CURLOPT_XFERINFODATA               :: XFERINFODATA;

    CURLOPT_AUTOREFERER                :: AUTOREFERER;

    CURLOPT_PROXYPORT                  :: PROXYPORT;

    CURLOPT_POSTFIELDSIZE              :: POSTFIELDSIZE;

    CURLOPT_HTTPPROXYTUNNEL            :: HTTPPROXYTUNNEL;

    CURLOPT_INTERFACE                  :: INTERFACE;

    CURLOPT_KRBLEVEL                   :: KRBLEVEL;

    CURLOPT_SSL_VERIFYPEER             :: SSL_VERIFYPEER;

    CURLOPT_CAINFO                     :: CAINFO;

    CURLOPT_MAXREDIRS                  :: MAXREDIRS;

    CURLOPT_FILETIME                   :: FILETIME;

    CURLOPT_TELNETOPTIONS              :: TELNETOPTIONS;

    CURLOPT_MAXCONNECTS                :: MAXCONNECTS;

    CURLOPT_FRESH_CONNECT              :: FRESH_CONNECT;

    CURLOPT_FORBID_REUSE               :: FORBID_REUSE;

    CURLOPT_RANDOM_FILE                :: RANDOM_FILE;

    CURLOPT_EGDSOCKET                  :: EGDSOCKET;

    CURLOPT_CONNECTTIMEOUT             :: CONNECTTIMEOUT;

    CURLOPT_HEADERFUNCTION             :: HEADERFUNCTION;

    CURLOPT_HTTPGET                    :: HTTPGET;

    CURLOPT_SSL_VERIFYHOST             :: SSL_VERIFYHOST;

    CURLOPT_COOKIEJAR                  :: COOKIEJAR;

    CURLOPT_SSL_CIPHER_LIST            :: SSL_CIPHER_LIST;

    CURLOPT_HTTP_VERSION               :: HTTP_VERSION;

    CURLOPT_FTP_USE_EPSV               :: FTP_USE_EPSV;

    CURLOPT_SSLCERTTYPE                :: SSLCERTTYPE;

    CURLOPT_SSLKEY                     :: SSLKEY;

    CURLOPT_SSLKEYTYPE                 :: SSLKEYTYPE;

    CURLOPT_SSLENGINE                  :: SSLENGINE;

    CURLOPT_SSLENGINE_DEFAULT          :: SSLENGINE_DEFAULT;

    CURLOPT_DNS_USE_GLOBAL_CACHE       :: DNS_USE_GLOBAL_CACHE;

    CURLOPT_DNS_CACHE_TIMEOUT          :: DNS_CACHE_TIMEOUT;

    CURLOPT_PREQUOTE                   :: PREQUOTE;

    CURLOPT_DEBUGFUNCTION              :: DEBUGFUNCTION;

    CURLOPT_DEBUGDATA                  :: DEBUGDATA;

    CURLOPT_COOKIESESSION              :: COOKIESESSION;

    CURLOPT_CAPATH                     :: CAPATH;

    CURLOPT_BUFFERSIZE                 :: BUFFERSIZE;

    CURLOPT_NOSIGNAL                   :: NOSIGNAL;

    CURLOPT_SHARE                      :: SHARE;

    CURLOPT_PROXYTYPE                  :: PROXYTYPE;

    CURLOPT_ACCEPT_ENCODING            :: ACCEPT_ENCODING;

    CURLOPT_PRIVATE                    :: PRIVATE;

    CURLOPT_HTTP200ALIASES             :: HTTP200ALIASES;

    CURLOPT_UNRESTRICTED_AUTH          :: UNRESTRICTED_AUTH;

    CURLOPT_FTP_USE_EPRT               :: FTP_USE_EPRT;

    CURLOPT_HTTPAUTH                   :: HTTPAUTH;

    CURLOPT_SSL_CTX_FUNCTION           :: SSL_CTX_FUNCTION;

    CURLOPT_SSL_CTX_DATA               :: SSL_CTX_DATA;

    CURLOPT_FTP_CREATE_MISSING_DIRS    :: FTP_CREATE_MISSING_DIRS;

    CURLOPT_PROXYAUTH                  :: PROXYAUTH;

    CURLOPT_SERVER_RESPONSE_TIMEOUT    :: SERVER_RESPONSE_TIMEOUT;

    CURLOPT_IPRESOLVE                  :: IPRESOLVE;

    CURLOPT_MAXFILESIZE                :: MAXFILESIZE;

    CURLOPT_INFILESIZE_LARGE           :: INFILESIZE_LARGE;

    CURLOPT_RESUME_FROM_LARGE          :: RESUME_FROM_LARGE;

    CURLOPT_MAXFILESIZE_LARGE          :: MAXFILESIZE_LARGE;

    CURLOPT_NETRC_FILE                 :: NETRC_FILE;

    CURLOPT_USE_SSL                    :: USE_SSL;

    CURLOPT_POSTFIELDSIZE_LARGE        :: POSTFIELDSIZE_LARGE;

    CURLOPT_TCP_NODELAY                :: TCP_NODELAY;

    CURLOPT_FTPSSLAUTH                 :: FTPSSLAUTH;

    CURLOPT_IOCTLFUNCTION              :: IOCTLFUNCTION;
    CURLOPT_IOCTLDATA                  :: IOCTLDATA;

    CURLOPT_FTP_ACCOUNT                :: FTP_ACCOUNT;

    CURLOPT_COOKIELIST                 :: COOKIELIST;

    CURLOPT_IGNORE_CONTENT_LENGTH      :: IGNORE_CONTENT_LENGTH;

    CURLOPT_FTP_SKIP_PASV_IP           :: FTP_SKIP_PASV_IP;

    CURLOPT_FTP_FILEMETHOD             :: FTP_FILEMETHOD;

    CURLOPT_LOCALPORT                  :: LOCALPORT;

    CURLOPT_LOCALPORTRANGE             :: LOCALPORTRANGE;

    CURLOPT_CONNECT_ONLY               :: CONNECT_ONLY;

    CURLOPT_CONV_FROM_NETWORK_FUNCTION :: CONV_FROM_NETWORK_FUNCTION;

    CURLOPT_CONV_TO_NETWORK_FUNCTION   :: CONV_TO_NETWORK_FUNCTION;

    CURLOPT_CONV_FROM_UTF8_FUNCTION    :: CONV_FROM_UTF8_FUNCTION;

    CURLOPT_MAX_SEND_SPEED_LARGE       :: MAX_SEND_SPEED_LARGE;
    CURLOPT_MAX_RECV_SPEED_LARGE       :: MAX_RECV_SPEED_LARGE;

    CURLOPT_FTP_ALTERNATIVE_TO_USER    :: FTP_ALTERNATIVE_TO_USER;

    CURLOPT_SOCKOPTFUNCTION            :: SOCKOPTFUNCTION;
    CURLOPT_SOCKOPTDATA                :: SOCKOPTDATA;

    CURLOPT_SSL_SESSIONID_CACHE        :: SSL_SESSIONID_CACHE;

    CURLOPT_SSH_AUTH_TYPES             :: SSH_AUTH_TYPES;

    CURLOPT_SSH_PUBLIC_KEYFILE         :: SSH_PUBLIC_KEYFILE;
    CURLOPT_SSH_PRIVATE_KEYFILE        :: SSH_PRIVATE_KEYFILE;

    CURLOPT_FTP_SSL_CCC                :: FTP_SSL_CCC;

    CURLOPT_TIMEOUT_MS                 :: TIMEOUT_MS;
    CURLOPT_CONNECTTIMEOUT_MS          :: CONNECTTIMEOUT_MS;

    CURLOPT_HTTP_TRANSFER_DECODING     :: HTTP_TRANSFER_DECODING;
    CURLOPT_HTTP_CONTENT_DECODING      :: HTTP_CONTENT_DECODING;

    CURLOPT_NEW_FILE_PERMS             :: NEW_FILE_PERMS;
    CURLOPT_NEW_DIRECTORY_PERMS        :: NEW_DIRECTORY_PERMS;

    CURLOPT_POSTREDIR                  :: POSTREDIR;

    CURLOPT_SSH_HOST_PUBLIC_KEY_MD5    :: SSH_HOST_PUBLIC_KEY_MD5;

    CURLOPT_OPENSOCKETFUNCTION         :: OPENSOCKETFUNCTION;
    CURLOPT_OPENSOCKETDATA             :: OPENSOCKETDATA;

    CURLOPT_COPYPOSTFIELDS             :: COPYPOSTFIELDS;

    CURLOPT_PROXY_TRANSFER_MODE        :: PROXY_TRANSFER_MODE;

    CURLOPT_SEEKFUNCTION               :: SEEKFUNCTION;
    CURLOPT_SEEKDATA                   :: SEEKDATA;

    CURLOPT_CRLFILE                    :: CRLFILE;

    CURLOPT_ISSUERCERT                 :: ISSUERCERT;

    CURLOPT_ADDRESS_SCOPE              :: ADDRESS_SCOPE;

    CURLOPT_CERTINFO                   :: CERTINFO;

    CURLOPT_USERNAME                   :: USERNAME;
    CURLOPT_PASSWORD                   :: PASSWORD;

    CURLOPT_PROXYUSERNAME              :: PROXYUSERNAME;
    CURLOPT_PROXYPASSWORD              :: PROXYPASSWORD;

    CURLOPT_NOPROXY                    :: NOPROXY;

    CURLOPT_TFTP_BLKSIZE               :: TFTP_BLKSIZE;

    CURLOPT_SOCKS5_GSSAPI_SERVICE      :: SOCKS5_GSSAPI_SERVICE;

    CURLOPT_SOCKS5_GSSAPI_NEC          :: SOCKS5_GSSAPI_NEC;

    CURLOPT_PROTOCOLS                  :: PROTOCOLS;

    CURLOPT_REDIR_PROTOCOLS            :: REDIR_PROTOCOLS;

    CURLOPT_SSH_KNOWNHOSTS             :: SSH_KNOWNHOSTS;

    CURLOPT_SSH_KEYFUNCTION            :: SSH_KEYFUNCTION;

    CURLOPT_SSH_KEYDATA                :: SSH_KEYDATA;

    CURLOPT_MAIL_FROM                  :: MAIL_FROM;

    CURLOPT_MAIL_RCPT                  :: MAIL_RCPT;

    CURLOPT_FTP_USE_PRET               :: FTP_USE_PRET;

    CURLOPT_RTSP_REQUEST               :: RTSP_REQUEST;

    CURLOPT_RTSP_SESSION_ID            :: RTSP_SESSION_ID;

    CURLOPT_RTSP_STREAM_URI            :: RTSP_STREAM_URI;

    CURLOPT_RTSP_TRANSPORT             :: RTSP_TRANSPORT;

    CURLOPT_RTSP_CLIENT_CSEQ           :: RTSP_CLIENT_CSEQ;

    CURLOPT_RTSP_SERVER_CSEQ           :: RTSP_SERVER_CSEQ;

    CURLOPT_INTERLEAVEDATA             :: INTERLEAVEDATA;

    CURLOPT_INTERLEAVEFUNCTION         :: INTERLEAVEFUNCTION;

    CURLOPT_WILDCARDMATCH              :: WILDCARDMATCH;

    CURLOPT_CHUNK_BGN_FUNCTION         :: CHUNK_BGN_FUNCTION;

    CURLOPT_CHUNK_END_FUNCTION         :: CHUNK_END_FUNCTION;

    CURLOPT_FNMATCH_FUNCTION           :: FNMATCH_FUNCTION;

    CURLOPT_CHUNK_DATA                 :: CHUNK_DATA;

    CURLOPT_FNMATCH_DATA               :: FNMATCH_DATA;

    CURLOPT_RESOLVE                    :: RESOLVE;

    CURLOPT_TLSAUTH_USERNAME           :: TLSAUTH_USERNAME;

    CURLOPT_TLSAUTH_PASSWORD           :: TLSAUTH_PASSWORD;

    CURLOPT_TLSAUTH_TYPE               :: TLSAUTH_TYPE;

    CURLOPT_TRANSFER_ENCODING          :: TRANSFER_ENCODING;

    CURLOPT_CLOSESOCKETFUNCTION        :: CLOSESOCKETFUNCTION;
    CURLOPT_CLOSESOCKETDATA            :: CLOSESOCKETDATA;

    CURLOPT_GSSAPI_DELEGATION          :: GSSAPI_DELEGATION;

    CURLOPT_DNS_SERVERS                :: DNS_SERVERS;

    CURLOPT_ACCEPTTIMEOUT_MS           :: ACCEPTTIMEOUT_MS;

    CURLOPT_TCP_KEEPALIVE              :: TCP_KEEPALIVE;

    CURLOPT_TCP_KEEPIDLE               :: TCP_KEEPIDLE;
    CURLOPT_TCP_KEEPINTVL              :: TCP_KEEPINTVL;

    CURLOPT_SSL_OPTIONS                :: SSL_OPTIONS;

    CURLOPT_MAIL_AUTH                  :: MAIL_AUTH;

    CURLOPT_SASL_IR                    :: SASL_IR;

    CURLOPT_XFERINFOFUNCTION           :: XFERINFOFUNCTION;

    CURLOPT_XOAUTH2_BEARER             :: XOAUTH2_BEARER;

    CURLOPT_DNS_INTERFACE              :: DNS_INTERFACE;

    CURLOPT_DNS_LOCAL_IP4              :: DNS_LOCAL_IP4;

    CURLOPT_DNS_LOCAL_IP6              :: DNS_LOCAL_IP6;

    CURLOPT_LOGIN_OPTIONS              :: LOGIN_OPTIONS;

    CURLOPT_SSL_ENABLE_NPN             :: SSL_ENABLE_NPN;

    CURLOPT_SSL_ENABLE_ALPN            :: SSL_ENABLE_ALPN;

    CURLOPT_EXPECT_100_TIMEOUT_MS      :: EXPECT_100_TIMEOUT_MS;

    CURLOPT_PROXYHEADER                :: PROXYHEADER;

    CURLOPT_HEADEROPT                  :: HEADEROPT;

    CURLOPT_PINNEDPUBLICKEY            :: PINNEDPUBLICKEY;

    CURLOPT_UNIX_SOCKET_PATH           :: UNIX_SOCKET_PATH;

    CURLOPT_SSL_VERIFYSTATUS           :: SSL_VERIFYSTATUS;

    CURLOPT_SSL_FALSESTART             :: SSL_FALSESTART;

    CURLOPT_PATH_AS_IS                 :: PATH_AS_IS;

    CURLOPT_PROXY_SERVICE_NAME         :: PROXY_SERVICE_NAME;

    CURLOPT_SERVICE_NAME               :: SERVICE_NAME;

    CURLOPT_PIPEWAIT                   :: PIPEWAIT;

    CURLOPT_DEFAULT_PROTOCOL           :: DEFAULT_PROTOCOL;

    CURLOPT_STREAM_WEIGHT              :: STREAM_WEIGHT;

    CURLOPT_STREAM_DEPENDS             :: STREAM_DEPENDS;

    CURLOPT_STREAM_DEPENDS_E           :: STREAM_DEPENDS_E;

    CURLOPT_TFTP_NO_OPTIONS            :: TFTP_NO_OPTIONS;

    CURLOPT_CONNECT_TO                 :: CONNECT_TO;

    CURLOPT_TCP_FASTOPEN               :: TCP_FASTOPEN;

    CURLOPT_KEEP_SENDING_ON_ERROR      :: KEEP_SENDING_ON_ERROR;

    CURLOPT_PROXY_CAINFO               :: PROXY_CAINFO;

    CURLOPT_PROXY_CAPATH               :: PROXY_CAPATH;

    CURLOPT_PROXY_SSL_VERIFYPEER       :: PROXY_SSL_VERIFYPEER;

    CURLOPT_PROXY_SSL_VERIFYHOST       :: PROXY_SSL_VERIFYHOST;

    CURLOPT_PROXY_SSLVERSION           :: PROXY_SSLVERSION;

    CURLOPT_PROXY_TLSAUTH_USERNAME     :: PROXY_TLSAUTH_USERNAME;

    CURLOPT_PROXY_TLSAUTH_PASSWORD     :: PROXY_TLSAUTH_PASSWORD;

    CURLOPT_PROXY_TLSAUTH_TYPE         :: PROXY_TLSAUTH_TYPE;

    CURLOPT_PROXY_SSLCERT              :: PROXY_SSLCERT;

    CURLOPT_PROXY_SSLCERTTYPE          :: PROXY_SSLCERTTYPE;

    CURLOPT_PROXY_SSLKEY               :: PROXY_SSLKEY;

    CURLOPT_PROXY_SSLKEYTYPE           :: PROXY_SSLKEYTYPE;

    CURLOPT_PROXY_KEYPASSWD            :: PROXY_KEYPASSWD;

    CURLOPT_PROXY_SSL_CIPHER_LIST      :: PROXY_SSL_CIPHER_LIST;

    CURLOPT_PROXY_CRLFILE              :: PROXY_CRLFILE;

    CURLOPT_PROXY_SSL_OPTIONS          :: PROXY_SSL_OPTIONS;

    CURLOPT_PRE_PROXY                  :: PRE_PROXY;

    CURLOPT_PROXY_PINNEDPUBLICKEY      :: PROXY_PINNEDPUBLICKEY;

    CURLOPT_ABSTRACT_UNIX_SOCKET       :: ABSTRACT_UNIX_SOCKET;

    CURLOPT_SUPPRESS_CONNECT_HEADERS   :: SUPPRESS_CONNECT_HEADERS;

    CURLOPT_REQUEST_TARGET             :: REQUEST_TARGET;

    CURLOPT_SOCKS5_AUTH                :: SOCKS5_AUTH;

    CURLOPT_SSH_COMPRESSION            :: SSH_COMPRESSION;

    CURLOPT_MIMEPOST                   :: MIMEPOST;

    CURLOPT_TIMEVALUE_LARGE            :: TIMEVALUE_LARGE;

    CURLOPT_HAPPY_EYEBALLS_TIMEOUT_MS  :: HAPPY_EYEBALLS_TIMEOUT_MS;

    CURLOPT_RESOLVER_START_FUNCTION    :: RESOLVER_START_FUNCTION;

    CURLOPT_RESOLVER_START_DATA        :: RESOLVER_START_DATA;

    CURLOPT_HAPROXYPROTOCOL            :: HAPROXYPROTOCOL;

    CURLOPT_DNS_SHUFFLE_ADDRESSES      :: DNS_SHUFFLE_ADDRESSES;

    CURLOPT_TLS13_CIPHERS              :: TLS13_CIPHERS;
    CURLOPT_PROXY_TLS13_CIPHERS        :: PROXY_TLS13_CIPHERS;

    CURLOPT_DISALLOW_USERNAME_IN_URL   :: DISALLOW_USERNAME_IN_URL;

    CURLOPT_DOH_URL                    :: DOH_URL;

    CURLOPT_UPLOAD_BUFFERSIZE          :: UPLOAD_BUFFERSIZE;

    CURLOPT_UPKEEP_INTERVAL_MS         :: UPKEEP_INTERVAL_MS;

    CURLOPT_CURLU                      :: CURLU;

    CURLOPT_TRAILERFUNCTION            :: TRAILERFUNCTION;

    CURLOPT_TRAILERDATA                :: TRAILERDATA;

    CURLOPT_HTTP09_ALLOWED             :: HTTP09_ALLOWED;

    CURLOPT_ALTSVC_CTRL                :: ALTSVC_CTRL;

    CURLOPT_ALTSVC                     :: ALTSVC;

    CURLOPT_MAXAGE_CONN                :: MAXAGE_CONN;

    CURLOPT_SASL_AUTHZID               :: SASL_AUTHZID;

    CURLOPT_MAIL_RCPT_ALLOWFAILS       :: MAIL_RCPT_ALLOWFAILS;

    CURLOPT_SSLCERT_BLOB               :: SSLCERT_BLOB;
    CURLOPT_SSLKEY_BLOB                :: SSLKEY_BLOB;
    CURLOPT_PROXY_SSLCERT_BLOB         :: PROXY_SSLCERT_BLOB;
    CURLOPT_PROXY_SSLKEY_BLOB          :: PROXY_SSLKEY_BLOB;
    CURLOPT_ISSUERCERT_BLOB            :: ISSUERCERT_BLOB;

    CURLOPT_PROXY_ISSUERCERT           :: PROXY_ISSUERCERT;
    CURLOPT_PROXY_ISSUERCERT_BLOB      :: PROXY_ISSUERCERT_BLOB;

    CURLOPT_SSL_EC_CURVES              :: SSL_EC_CURVES;

    CURLOPT_HSTS_CTRL                  :: HSTS_CTRL;

    CURLOPT_HSTS                       :: HSTS;

    CURLOPT_HSTSREADFUNCTION           :: HSTSREADFUNCTION;
    CURLOPT_HSTSREADDATA               :: HSTSREADDATA;

    CURLOPT_HSTSWRITEFUNCTION          :: HSTSWRITEFUNCTION;
    CURLOPT_HSTSWRITEDATA              :: HSTSWRITEDATA;

    CURLOPT_AWS_SIGV4                  :: AWS_SIGV4;

    CURLOPT_DOH_SSL_VERIFYPEER         :: DOH_SSL_VERIFYPEER;

    CURLOPT_DOH_SSL_VERIFYHOST         :: DOH_SSL_VERIFYHOST;

    CURLOPT_DOH_SSL_VERIFYSTATUS       :: DOH_SSL_VERIFYSTATUS;

    CURLOPT_CAINFO_BLOB                :: CAINFO_BLOB;

    CURLOPT_PROXY_CAINFO_BLOB          :: PROXY_CAINFO_BLOB;

    CURLOPT_SSH_HOST_PUBLIC_KEY_SHA256 :: SSH_HOST_PUBLIC_KEY_SHA256;

    CURLOPT_PREREQFUNCTION             :: PREREQFUNCTION;

    CURLOPT_PREREQDATA                 :: PREREQDATA;

    CURLOPT_MAXLIFETIME_CONN           :: MAXLIFETIME_CONN;

    CURLOPT_MIME_OPTIONS               :: MIME_OPTIONS;

    CURLOPT_SSH_HOSTKEYFUNCTION        :: SSH_HOSTKEYFUNCTION;

    CURLOPT_SSH_HOSTKEYDATA            :: SSH_HOSTKEYDATA;

    CURLOPT_PROTOCOLS_STR              :: PROTOCOLS_STR;

    CURLOPT_REDIR_PROTOCOLS_STR        :: REDIR_PROTOCOLS_STR;

    CURLOPT_WS_OPTIONS                 :: WS_OPTIONS;

    CURLOPT_CA_CACHE_TIMEOUT           :: CA_CACHE_TIMEOUT;

    CURLOPT_QUICK_EXIT                 :: QUICK_EXIT;

    CURLOPT_HAPROXY_CLIENT_IP          :: HAPROXY_CLIENT_IP;

    CURLOPT_SERVER_RESPONSE_TIMEOUT_MS :: SERVER_RESPONSE_TIMEOUT_MS;

    CURLOPT_ECH                        :: ECH;

    CURLOPT_TCP_KEEPCNT                :: TCP_KEEPCNT;

    CURLOPT_UPLOAD_FLAGS               :: UPLOAD_FLAGS;

    CURLOPT_SSL_SIGNATURE_ALGORITHMS   :: SSL_SIGNATURE_ALGORITHMS;

    CURLOPT_HTTPSIG_ALGORITHM          :: HTTPSIG_ALGORITHM;

    CURLOPT_HTTPSIG_KEY                :: HTTPSIG_KEY;

    CURLOPT_HTTPSIG_KEYID              :: HTTPSIG_KEYID;

    CURLOPT_HTTPSIG_HEADERS            :: HTTPSIG_HEADERS;

    CURLOPT_LASTENTRY                  :: LASTENTRY;
}

CURL_NETRC_OPTION :: enum u32 {
    CURL_NETRC_LAST :: 3;
}

CURL_TLSAUTH :: enum u32 {
    LAST :: 2;

    CURL_TLSAUTH_LAST :: LAST;
}

curl_TimeCond :: enum u32 {
    CURL_TIMECOND_LAST :: 4;
}

curl_strequal :: (s1: *u8, s2: *u8) -> s32 #foreign libcurl;
curl_strnequal :: (s1: *u8, s2: *u8, n: u64) -> s32 #foreign libcurl;

curl_mime :: struct {}
curl_mimepart :: struct {}

curl_mime_init :: (easy: *CURL) -> *curl_mime #foreign libcurl;

curl_mime_free :: (mime: *curl_mime) #foreign libcurl;

curl_mime_addpart :: (mime: *curl_mime) -> *curl_mimepart #foreign libcurl;

curl_mime_name :: (part: *curl_mimepart, name: *u8) -> CURLcode #foreign libcurl;

curl_mime_filename :: (part: *curl_mimepart, filename: *u8) -> CURLcode #foreign libcurl;

curl_mime_type :: (part: *curl_mimepart, mimetype: *u8) -> CURLcode #foreign libcurl;

curl_mime_encoder :: (part: *curl_mimepart, encoding: *u8) -> CURLcode #foreign libcurl;

curl_mime_data :: (part: *curl_mimepart, data: *u8, datasize: u64) -> CURLcode #foreign libcurl;

curl_mime_filedata :: (part: *curl_mimepart, filename: *u8) -> CURLcode #foreign libcurl;

curl_mime_data_cb :: (part: *curl_mimepart, datasize: curl_off_t, readfunc: curl_read_callback, seekfunc: curl_seek_callback, freefunc: curl_free_callback, arg: *void) -> CURLcode #foreign libcurl;

curl_mime_subparts :: (part: *curl_mimepart, subparts: *curl_mime) -> CURLcode #foreign libcurl;

curl_mime_headers :: (part: *curl_mimepart, headers: *curl_slist, take_ownership: s32) -> CURLcode #foreign libcurl;

CURLformoption :: enum u32 {
    NOTHING        :: 0;
    COPYNAME       :: 1;
    PTRNAME        :: 2;
    NAMELENGTH     :: 3;
    COPYCONTENTS   :: 4;
    PTRCONTENTS    :: 5;
    CONTENTSLENGTH :: 6;
    FILECONTENT    :: 7;
    ARRAY          :: 8;
    OBSOLETE       :: 9;
    FILE           :: 10;

    BUFFER         :: 11;
    BUFFERPTR      :: 12;
    BUFFERLENGTH   :: 13;

    CONTENTTYPE    :: 14;
    CONTENTHEADER  :: 15;
    FILENAME       :: 16;
    END            :: 17;
    OBSOLETE2      :: 18;

    STREAM         :: 19;
    CONTENTLEN     :: 20;

    LASTENTRY      :: 21;

    CURLFORM_NOTHING        :: NOTHING;
    CURLFORM_COPYNAME       :: COPYNAME;
    CURLFORM_PTRNAME        :: PTRNAME;
    CURLFORM_NAMELENGTH     :: NAMELENGTH;
    CURLFORM_COPYCONTENTS   :: COPYCONTENTS;
    CURLFORM_PTRCONTENTS    :: PTRCONTENTS;
    CURLFORM_CONTENTSLENGTH :: CONTENTSLENGTH;
    CURLFORM_FILECONTENT    :: FILECONTENT;
    CURLFORM_ARRAY          :: ARRAY;
    CURLFORM_OBSOLETE       :: OBSOLETE;
    CURLFORM_FILE           :: FILE;

    CURLFORM_BUFFER         :: BUFFER;
    CURLFORM_BUFFERPTR      :: BUFFERPTR;
    CURLFORM_BUFFERLENGTH   :: BUFFERLENGTH;

    CURLFORM_CONTENTTYPE    :: CONTENTTYPE;
    CURLFORM_CONTENTHEADER  :: CONTENTHEADER;
    CURLFORM_FILENAME       :: FILENAME;
    CURLFORM_END            :: END;
    CURLFORM_OBSOLETE2      :: OBSOLETE2;

    CURLFORM_STREAM         :: STREAM;
    CURLFORM_CONTENTLEN     :: CONTENTLEN;

    CURLFORM_LASTENTRY      :: LASTENTRY;
}

curl_forms :: struct {
    option: CURLformoption;
    value:  *u8;
}

CURLFORMcode :: enum u32 {
    OK             :: 0;

    MEMORY         :: 1;
    OPTION_TWICE   :: 2;
    NULL           :: 3;
    UNKNOWN_OPTION :: 4;
    INCOMPLETE     :: 5;
    ILLEGAL_ARRAY  :: 6;

    DISABLED       :: 7;

    LAST           :: 8;

    CURL_FORMADD_OK             :: OK;

    CURL_FORMADD_MEMORY         :: MEMORY;
    CURL_FORMADD_OPTION_TWICE   :: OPTION_TWICE;
    CURL_FORMADD_NULL           :: NULL;
    CURL_FORMADD_UNKNOWN_OPTION :: UNKNOWN_OPTION;
    CURL_FORMADD_INCOMPLETE     :: INCOMPLETE;
    CURL_FORMADD_ILLEGAL_ARRAY  :: ILLEGAL_ARRAY;

    CURL_FORMADD_DISABLED       :: DISABLED;

    CURL_FORMADD_LAST           :: LAST;
}

curl_formadd :: (httppost: **curl_httppost, last_post: **curl_httppost, __args: ..Any) -> CURLFORMcode #foreign libcurl;

curl_formget_callback :: #type (arg: *void, buf: *u8, len: u64) -> u64 #c_call;

curl_formget :: (form: *curl_httppost, arg: *void, append: curl_formget_callback) -> s32 #foreign libcurl;

curl_formfree :: (form: *curl_httppost) #foreign libcurl;

curl_getenv :: (variable: *u8) -> *u8 #foreign libcurl;

curl_version :: () -> *u8 #foreign libcurl;

curl_easy_escape :: (curl: *CURL, _string: *u8, length: s32) -> *u8 #foreign libcurl;

curl_escape :: (_string: *u8, length: s32) -> *u8 #foreign libcurl;

curl_easy_unescape :: (curl: *CURL, _string: *u8, inlength: s32, outlength: *s32) -> *u8 #foreign libcurl;

curl_unescape :: (_string: *u8, length: s32) -> *u8 #foreign libcurl;

curl_free :: (p: *void) #foreign libcurl;

curl_global_init :: (flags: curl_long) -> CURLcode #foreign libcurl;

curl_global_init_mem :: (flags: curl_long, m: curl_malloc_callback, f: curl_free_callback, r: curl_realloc_callback, s: curl_strdup_callback, c: curl_calloc_callback) -> CURLcode #foreign libcurl;

curl_global_cleanup :: () #foreign libcurl;

curl_global_trace :: (config: *u8) -> CURLcode #foreign libcurl;

curl_ssl_backend :: struct {
    id:   curl_sslbackend;
    name: *u8;
}

CURLsslset :: enum u32 {
    OK              :: 0;
    UNKNOWN_BACKEND :: 1;
    TOO_LATE        :: 2;
    NO_BACKENDS     :: 3;

    CURLSSLSET_OK              :: OK;
    CURLSSLSET_UNKNOWN_BACKEND :: UNKNOWN_BACKEND;
    CURLSSLSET_TOO_LATE        :: TOO_LATE;
    CURLSSLSET_NO_BACKENDS     :: NO_BACKENDS;
}

curl_global_sslset :: (id: curl_sslbackend, name: *u8, avail: ***curl_ssl_backend) -> CURLsslset #foreign libcurl;

curl_slist_append :: (list: *curl_slist, data: *u8) -> *curl_slist #foreign libcurl;

curl_slist_free_all :: (list: *curl_slist) #foreign libcurl;

curl_getdate :: (p: *u8, unused: *s64) -> s64 #foreign libcurl;

curl_certinfo :: struct {
    num_of_certs: s32;
    certinfo:     **curl_slist;
}

curl_tlssessioninfo :: struct {
    backend:   curl_sslbackend;
    internals: *void;
}

CURLINFO :: enum u32 {
    NONE                      :: 0;
    EFFECTIVE_URL             :: 1048577;
    RESPONSE_CODE             :: 2097154;
    TOTAL_TIME                :: 3145731;
    NAMELOOKUP_TIME           :: 3145732;
    CONNECT_TIME              :: 3145733;
    PRETRANSFER_TIME          :: 3145734;
    SIZE_UPLOAD               :: 3145735;
    SIZE_UPLOAD_T             :: 6291463;
    SIZE_DOWNLOAD             :: 3145736;
    SIZE_DOWNLOAD_T           :: 6291464;
    SPEED_DOWNLOAD            :: 3145737;
    SPEED_DOWNLOAD_T          :: 6291465;
    SPEED_UPLOAD              :: 3145738;
    SPEED_UPLOAD_T            :: 6291466;
    HEADER_SIZE               :: 2097163;
    REQUEST_SIZE              :: 2097164;
    SSL_VERIFYRESULT          :: 2097165;
    FILETIME                  :: 2097166;
    FILETIME_T                :: 6291470;
    CONTENT_LENGTH_DOWNLOAD   :: 3145743;
    CONTENT_LENGTH_DOWNLOAD_T :: 6291471;
    CONTENT_LENGTH_UPLOAD     :: 3145744;
    CONTENT_LENGTH_UPLOAD_T   :: 6291472;
    STARTTRANSFER_TIME        :: 3145745;
    CONTENT_TYPE              :: 1048594;
    REDIRECT_TIME             :: 3145747;
    REDIRECT_COUNT            :: 2097172;
    PRIVATE                   :: 1048597;
    HTTP_CONNECTCODE          :: 2097174;
    HTTPAUTH_AVAIL            :: 2097175;
    PROXYAUTH_AVAIL           :: 2097176;
    OS_ERRNO                  :: 2097177;
    NUM_CONNECTS              :: 2097178;
    SSL_ENGINES               :: 4194331;
    COOKIELIST                :: 4194332;
    LASTSOCKET                :: 2097181;
    FTP_ENTRY_PATH            :: 1048606;
    REDIRECT_URL              :: 1048607;
    PRIMARY_IP                :: 1048608;
    APPCONNECT_TIME           :: 3145761;
    CERTINFO                  :: 4194338;
    CONDITION_UNMET           :: 2097187;
    RTSP_SESSION_ID           :: 1048612;
    RTSP_CLIENT_CSEQ          :: 2097189;
    RTSP_SERVER_CSEQ          :: 2097190;
    RTSP_CSEQ_RECV            :: 2097191;
    PRIMARY_PORT              :: 2097192;
    LOCAL_IP                  :: 1048617;
    LOCAL_PORT                :: 2097194;
    TLS_SESSION               :: 4194347;
    ACTIVESOCKET              :: 5242924;
    TLS_SSL_PTR               :: 4194349;
    HTTP_VERSION              :: 2097198;
    PROXY_SSL_VERIFYRESULT    :: 2097199;
    PROTOCOL                  :: 2097200;
    SCHEME                    :: 1048625;
    TOTAL_TIME_T              :: 6291506;
    NAMELOOKUP_TIME_T         :: 6291507;
    CONNECT_TIME_T            :: 6291508;
    PRETRANSFER_TIME_T        :: 6291509;
    STARTTRANSFER_TIME_T      :: 6291510;
    REDIRECT_TIME_T           :: 6291511;
    APPCONNECT_TIME_T         :: 6291512;
    RETRY_AFTER               :: 6291513;
    EFFECTIVE_METHOD          :: 1048634;
    PROXY_ERROR               :: 2097211;
    REFERER                   :: 1048636;
    CAINFO                    :: 1048637;
    CAPATH                    :: 1048638;
    XFER_ID                   :: 6291519;
    CONN_ID                   :: 6291520;
    QUEUE_TIME_T              :: 6291521;
    USED_PROXY                :: 2097218;
    POSTTRANSFER_TIME_T       :: 6291523;
    EARLYDATA_SENT_T          :: 6291524;
    HTTPAUTH_USED             :: 2097221;
    PROXYAUTH_USED            :: 2097222;
    SIZE_DELIVERED            :: 6291527;
    LASTONE                   :: 71;

    CURLINFO_NONE                      :: NONE;
    CURLINFO_EFFECTIVE_URL             :: EFFECTIVE_URL;
    CURLINFO_RESPONSE_CODE             :: RESPONSE_CODE;
    CURLINFO_TOTAL_TIME                :: TOTAL_TIME;
    CURLINFO_NAMELOOKUP_TIME           :: NAMELOOKUP_TIME;
    CURLINFO_CONNECT_TIME              :: CONNECT_TIME;
    CURLINFO_PRETRANSFER_TIME          :: PRETRANSFER_TIME;
    CURLINFO_SIZE_UPLOAD               :: SIZE_UPLOAD;
    CURLINFO_SIZE_UPLOAD_T             :: SIZE_UPLOAD_T;
    CURLINFO_SIZE_DOWNLOAD             :: SIZE_DOWNLOAD;
    CURLINFO_SIZE_DOWNLOAD_T           :: SIZE_DOWNLOAD_T;
    CURLINFO_SPEED_DOWNLOAD            :: SPEED_DOWNLOAD;
    CURLINFO_SPEED_DOWNLOAD_T          :: SPEED_DOWNLOAD_T;
    CURLINFO_SPEED_UPLOAD              :: SPEED_UPLOAD;
    CURLINFO_SPEED_UPLOAD_T            :: SPEED_UPLOAD_T;
    CURLINFO_HEADER_SIZE               :: HEADER_SIZE;
    CURLINFO_REQUEST_SIZE              :: REQUEST_SIZE;
    CURLINFO_SSL_VERIFYRESULT          :: SSL_VERIFYRESULT;
    CURLINFO_FILETIME                  :: FILETIME;
    CURLINFO_FILETIME_T                :: FILETIME_T;
    CURLINFO_CONTENT_LENGTH_DOWNLOAD   :: CONTENT_LENGTH_DOWNLOAD;
    CURLINFO_CONTENT_LENGTH_DOWNLOAD_T :: CONTENT_LENGTH_DOWNLOAD_T;
    CURLINFO_CONTENT_LENGTH_UPLOAD     :: CONTENT_LENGTH_UPLOAD;
    CURLINFO_CONTENT_LENGTH_UPLOAD_T   :: CONTENT_LENGTH_UPLOAD_T;
    CURLINFO_STARTTRANSFER_TIME        :: STARTTRANSFER_TIME;
    CURLINFO_CONTENT_TYPE              :: CONTENT_TYPE;
    CURLINFO_REDIRECT_TIME             :: REDIRECT_TIME;
    CURLINFO_REDIRECT_COUNT            :: REDIRECT_COUNT;
    CURLINFO_PRIVATE                   :: PRIVATE;
    CURLINFO_HTTP_CONNECTCODE          :: HTTP_CONNECTCODE;
    CURLINFO_HTTPAUTH_AVAIL            :: HTTPAUTH_AVAIL;
    CURLINFO_PROXYAUTH_AVAIL           :: PROXYAUTH_AVAIL;
    CURLINFO_OS_ERRNO                  :: OS_ERRNO;
    CURLINFO_NUM_CONNECTS              :: NUM_CONNECTS;
    CURLINFO_SSL_ENGINES               :: SSL_ENGINES;
    CURLINFO_COOKIELIST                :: COOKIELIST;
    CURLINFO_LASTSOCKET                :: LASTSOCKET;
    CURLINFO_FTP_ENTRY_PATH            :: FTP_ENTRY_PATH;
    CURLINFO_REDIRECT_URL              :: REDIRECT_URL;
    CURLINFO_PRIMARY_IP                :: PRIMARY_IP;
    CURLINFO_APPCONNECT_TIME           :: APPCONNECT_TIME;
    CURLINFO_CERTINFO                  :: CERTINFO;
    CURLINFO_CONDITION_UNMET           :: CONDITION_UNMET;
    CURLINFO_RTSP_SESSION_ID           :: RTSP_SESSION_ID;
    CURLINFO_RTSP_CLIENT_CSEQ          :: RTSP_CLIENT_CSEQ;
    CURLINFO_RTSP_SERVER_CSEQ          :: RTSP_SERVER_CSEQ;
    CURLINFO_RTSP_CSEQ_RECV            :: RTSP_CSEQ_RECV;
    CURLINFO_PRIMARY_PORT              :: PRIMARY_PORT;
    CURLINFO_LOCAL_IP                  :: LOCAL_IP;
    CURLINFO_LOCAL_PORT                :: LOCAL_PORT;
    CURLINFO_TLS_SESSION               :: TLS_SESSION;
    CURLINFO_ACTIVESOCKET              :: ACTIVESOCKET;
    CURLINFO_TLS_SSL_PTR               :: TLS_SSL_PTR;
    CURLINFO_HTTP_VERSION              :: HTTP_VERSION;
    CURLINFO_PROXY_SSL_VERIFYRESULT    :: PROXY_SSL_VERIFYRESULT;
    CURLINFO_PROTOCOL                  :: PROTOCOL;
    CURLINFO_SCHEME                    :: SCHEME;
    CURLINFO_TOTAL_TIME_T              :: TOTAL_TIME_T;
    CURLINFO_NAMELOOKUP_TIME_T         :: NAMELOOKUP_TIME_T;
    CURLINFO_CONNECT_TIME_T            :: CONNECT_TIME_T;
    CURLINFO_PRETRANSFER_TIME_T        :: PRETRANSFER_TIME_T;
    CURLINFO_STARTTRANSFER_TIME_T      :: STARTTRANSFER_TIME_T;
    CURLINFO_REDIRECT_TIME_T           :: REDIRECT_TIME_T;
    CURLINFO_APPCONNECT_TIME_T         :: APPCONNECT_TIME_T;
    CURLINFO_RETRY_AFTER               :: RETRY_AFTER;
    CURLINFO_EFFECTIVE_METHOD          :: EFFECTIVE_METHOD;
    CURLINFO_PROXY_ERROR               :: PROXY_ERROR;
    CURLINFO_REFERER                   :: REFERER;
    CURLINFO_CAINFO                    :: CAINFO;
    CURLINFO_CAPATH                    :: CAPATH;
    CURLINFO_XFER_ID                   :: XFER_ID;
    CURLINFO_CONN_ID                   :: CONN_ID;
    CURLINFO_QUEUE_TIME_T              :: QUEUE_TIME_T;
    CURLINFO_USED_PROXY                :: USED_PROXY;
    CURLINFO_POSTTRANSFER_TIME_T       :: POSTTRANSFER_TIME_T;
    CURLINFO_EARLYDATA_SENT_T          :: EARLYDATA_SENT_T;
    CURLINFO_HTTPAUTH_USED             :: HTTPAUTH_USED;
    CURLINFO_PROXYAUTH_USED            :: PROXYAUTH_USED;
    CURLINFO_SIZE_DELIVERED            :: SIZE_DELIVERED;
    CURLINFO_LASTONE                   :: LASTONE;
}

curl_closepolicy :: enum u32 {
    NONE                :: 0;

    OLDEST              :: 1;
    LEAST_RECENTLY_USED :: 2;
    LEAST_TRAFFIC       :: 3;
    SLOWEST             :: 4;
    CALLBACK            :: 5;

    LAST                :: 6;

    CURLCLOSEPOLICY_NONE                :: NONE;

    CURLCLOSEPOLICY_OLDEST              :: OLDEST;
    CURLCLOSEPOLICY_LEAST_RECENTLY_USED :: LEAST_RECENTLY_USED;
    CURLCLOSEPOLICY_LEAST_TRAFFIC       :: LEAST_TRAFFIC;
    CURLCLOSEPOLICY_SLOWEST             :: SLOWEST;
    CURLCLOSEPOLICY_CALLBACK            :: CALLBACK;

    CURLCLOSEPOLICY_LAST                :: LAST;
}

curl_lock_data :: enum u32 {
    NONE        :: 0;

    SHARE       :: 1;
    COOKIE      :: 2;
    DNS         :: 3;
    SSL_SESSION :: 4;
    CONNECT     :: 5;
    PSL         :: 6;
    HSTS        :: 7;
    LAST        :: 8;

    CURL_LOCK_DATA_NONE        :: NONE;

    CURL_LOCK_DATA_SHARE       :: SHARE;
    CURL_LOCK_DATA_COOKIE      :: COOKIE;
    CURL_LOCK_DATA_DNS         :: DNS;
    CURL_LOCK_DATA_SSL_SESSION :: SSL_SESSION;
    CURL_LOCK_DATA_CONNECT     :: CONNECT;
    CURL_LOCK_DATA_PSL         :: PSL;
    CURL_LOCK_DATA_HSTS        :: HSTS;
    CURL_LOCK_DATA_LAST        :: LAST;
}

curl_lock_access :: enum u32 {
    NONE   :: 0;
    SHARED :: 1;
    SINGLE :: 2;
    LAST   :: 3;

    CURL_LOCK_ACCESS_NONE   :: NONE;
    CURL_LOCK_ACCESS_SHARED :: SHARED;
    CURL_LOCK_ACCESS_SINGLE :: SINGLE;
    CURL_LOCK_ACCESS_LAST   :: LAST;
}

curl_lock_function :: #type (handle: *CURL, data: curl_lock_data, locktype: curl_lock_access, userptr: *void) -> void #c_call;
curl_unlock_function :: #type (handle: *CURL, data: curl_lock_data, userptr: *void) -> void #c_call;

CURLSHcode :: enum u32 {
    OK           :: 0;
    BAD_OPTION   :: 1;
    IN_USE       :: 2;
    INVALID      :: 3;
    NOMEM        :: 4;
    NOT_BUILT_IN :: 5;
    LAST         :: 6;

    CURLSHE_OK           :: OK;
    CURLSHE_BAD_OPTION   :: BAD_OPTION;
    CURLSHE_IN_USE       :: IN_USE;
    CURLSHE_INVALID      :: INVALID;
    CURLSHE_NOMEM        :: NOMEM;
    CURLSHE_NOT_BUILT_IN :: NOT_BUILT_IN;
    CURLSHE_LAST         :: LAST;
}

CURLSHoption :: enum u32 {
    NONE       :: 0;
    SHARE      :: 1;
    UNSHARE    :: 2;
    LOCKFUNC   :: 3;
    UNLOCKFUNC :: 4;
    USERDATA   :: 5;

    LAST       :: 6;

    CURLSHOPT_NONE       :: NONE;
    CURLSHOPT_SHARE      :: SHARE;
    CURLSHOPT_UNSHARE    :: UNSHARE;
    CURLSHOPT_LOCKFUNC   :: LOCKFUNC;
    CURLSHOPT_UNLOCKFUNC :: UNLOCKFUNC;
    CURLSHOPT_USERDATA   :: USERDATA;

    CURLSHOPT_LAST       :: LAST;
}

curl_share_init :: () -> *CURLSH #foreign libcurl;
curl_share_setopt :: (sh: *CURLSH, option: CURLSHoption, __args: ..Any) -> CURLSHcode #foreign libcurl;
curl_share_cleanup :: (sh: *CURLSH) -> CURLSHcode #foreign libcurl;

CURLversion :: enum u32 {
    FIRST    :: 0;
    SECOND   :: 1;
    THIRD    :: 2;
    FOURTH   :: 3;
    FIFTH    :: 4;
    SIXTH    :: 5;
    SEVENTH  :: 6;
    EIGHTH   :: 7;
    NINTH    :: 8;
    TENTH    :: 9;
    ELEVENTH :: 10;
    TWELFTH  :: 11;
    LAST     :: 12;

    CURLVERSION_FIRST    :: FIRST;
    CURLVERSION_SECOND   :: SECOND;
    CURLVERSION_THIRD    :: THIRD;
    CURLVERSION_FOURTH   :: FOURTH;
    CURLVERSION_FIFTH    :: FIFTH;
    CURLVERSION_SIXTH    :: SIXTH;
    CURLVERSION_SEVENTH  :: SEVENTH;
    CURLVERSION_EIGHTH   :: EIGHTH;
    CURLVERSION_NINTH    :: NINTH;
    CURLVERSION_TENTH    :: TENTH;
    CURLVERSION_ELEVENTH :: ELEVENTH;
    CURLVERSION_TWELFTH  :: TWELFTH;
    CURLVERSION_LAST     :: LAST;
}

curl_version_info_data :: struct {
    age:             CURLversion;
    version:         *u8;
    version_num:     u32;
    host:            *u8;
    features:        s32;
    ssl_version:     *u8;
    ssl_version_num: curl_long;
    libz_version:    *u8;

    protocols:       **u8;

    ares:            *u8;
    ares_num:        s32;

    libidn:          *u8;

    iconv_ver_num:   s32;

    libssh_version:  *u8;

    brotli_ver_num:  u32;

    brotli_version:  *u8;

    nghttp2_ver_num: u32;

    nghttp2_version: *u8;
    quic_version:    *u8;

    cainfo:          *u8;

    capath:          *u8;

    zstd_ver_num:    u32;

    zstd_version:    *u8;

    hyper_version:   *u8;

    gsasl_version:   *u8;

    feature_names:   **u8;

    rtmp_version:    *u8;
}

curl_version_info :: (stamp: CURLversion) -> *curl_version_info_data #foreign libcurl;

curl_easy_strerror :: (error: CURLcode) -> *u8 #foreign libcurl;

curl_share_strerror :: (error: CURLSHcode) -> *u8 #foreign libcurl;

curl_easy_pause :: (curl: *CURL, action: s32) -> CURLcode #foreign libcurl;

curl_easy_ssls_import :: (curl: *CURL, session_key: *u8, shmac: *u8, shmac_len: u64, sdata: *u8, sdata_len: u64) -> CURLcode #foreign libcurl;

curl_ssls_export_cb :: #type (curl: *CURL, userptr: *void, session_key: *u8, shmac: *u8, shmac_len: u64, sdata: *u8, sdata_len: u64, valid_until: curl_off_t, ietf_tls_id: s32, alpn: *u8, earlydata_max: u64) -> CURLcode #c_call;

curl_easy_ssls_export :: (curl: *CURL, export_fn: curl_ssls_export_cb, userptr: *void) -> CURLcode #foreign libcurl;

curl_blob :: struct {
    data:  *void;
    len:   u64;
    flags: u32;

    #scope_module
    _:     [0] u8 #align 8; // Force curl_blob alignment to match the C/C++ equivalent
    #scope_export
}

curl_easy_init :: () -> *CURL #foreign libcurl;
curl_easy_setopt :: (curl: *CURL, option: CURLoption, __args: ..Any) -> CURLcode #foreign libcurl;
curl_easy_perform :: (curl: *CURL) -> CURLcode #foreign libcurl;
curl_easy_cleanup :: (curl: *CURL) #foreign libcurl;

curl_easy_getinfo :: (curl: *CURL, info: CURLINFO, __args: ..Any) -> CURLcode #foreign libcurl;

curl_easy_duphandle :: (curl: *CURL) -> *CURL #foreign libcurl;

curl_easy_reset :: (curl: *CURL) #foreign libcurl;

curl_easy_recv :: (curl: *CURL, buffer: *void, buflen: u64, n: *u64) -> CURLcode #foreign libcurl;

curl_easy_send :: (curl: *CURL, buffer: *void, buflen: u64, n: *u64) -> CURLcode #foreign libcurl;

curl_easy_upkeep :: (curl: *CURL) -> CURLcode #foreign libcurl;

CURLM :: void;

CURLMcode :: enum s32 {
    CALL_MULTI_PERFORM    :: -1;

    OK                    :: 0;
    BAD_HANDLE            :: 1;
    BAD_EASY_HANDLE       :: 2;
    OUT_OF_MEMORY         :: 3;
    INTERNAL_ERROR        :: 4;
    BAD_SOCKET            :: 5;
    UNKNOWN_OPTION        :: 6;
    ADDED_ALREADY         :: 7;

    RECURSIVE_API_CALL    :: 8;

    WAKEUP_FAILURE        :: 9;
    BAD_FUNCTION_ARGUMENT :: 10;
    ABORTED_BY_CALLBACK   :: 11;
    UNRECOVERABLE_POLL    :: 12;
    LAST                  :: 13;

    CURLM_CALL_MULTI_PERFORM    :: CALL_MULTI_PERFORM;

    CURLM_OK                    :: OK;
    CURLM_BAD_HANDLE            :: BAD_HANDLE;
    CURLM_BAD_EASY_HANDLE       :: BAD_EASY_HANDLE;
    CURLM_OUT_OF_MEMORY         :: OUT_OF_MEMORY;
    CURLM_INTERNAL_ERROR        :: INTERNAL_ERROR;
    CURLM_BAD_SOCKET            :: BAD_SOCKET;
    CURLM_UNKNOWN_OPTION        :: UNKNOWN_OPTION;
    CURLM_ADDED_ALREADY         :: ADDED_ALREADY;

    CURLM_RECURSIVE_API_CALL    :: RECURSIVE_API_CALL;

    CURLM_WAKEUP_FAILURE        :: WAKEUP_FAILURE;
    CURLM_BAD_FUNCTION_ARGUMENT :: BAD_FUNCTION_ARGUMENT;
    CURLM_ABORTED_BY_CALLBACK   :: ABORTED_BY_CALLBACK;
    CURLM_UNRECOVERABLE_POLL    :: UNRECOVERABLE_POLL;
    CURLM_LAST                  :: LAST;
}

CURLMSG :: enum u32 {
    NONE :: 0;
    DONE :: 1;

    LAST :: 2;

    CURLMSG_NONE :: NONE;
    CURLMSG_DONE :: DONE;

    CURLMSG_LAST :: LAST;
}

CURLMsg :: struct {
    msg:         CURLMSG;
    easy_handle: *CURL;
    data:        union {
        whatever: *void;
        result:   CURLcode;
    };
}

curl_waitfd :: struct {
    fd:      curl_socket_t;
    events:  s16;
    revents: s16;
}

curl_multi_init :: () -> *CURLM #foreign libcurl;

curl_multi_add_handle :: (m: *CURLM, curl: *CURL) -> CURLMcode #foreign libcurl;

curl_multi_remove_handle :: (m: *CURLM, curl: *CURL) -> CURLMcode #foreign libcurl;

curl_multi_fdset :: (m: *CURLM, read_fd_set: *void, write_fd_set: *void, exc_fd_set: *void, max_fd: *s32) -> CURLMcode #foreign libcurl;

curl_multi_wait :: (m: *CURLM, extra_fds: *curl_waitfd, extra_nfds: u32, timeout_ms: s32, ret: *s32) -> CURLMcode #foreign libcurl;

curl_multi_poll :: (m: *CURLM, extra_fds: *curl_waitfd, extra_nfds: u32, timeout_ms: s32, ret: *s32) -> CURLMcode #foreign libcurl;

curl_multi_wakeup :: (m: *CURLM) -> CURLMcode #foreign libcurl;

curl_multi_perform :: (m: *CURLM, running_handles: *s32) -> CURLMcode #foreign libcurl;

curl_multi_cleanup :: (m: *CURLM) -> CURLMcode #foreign libcurl;

curl_multi_info_read :: (m: *CURLM, msgs_in_queue: *s32) -> *CURLMsg #foreign libcurl;

curl_multi_strerror :: (error: CURLMcode) -> *u8 #foreign libcurl;

curl_socket_callback :: #type (easy: *CURL, s: curl_socket_t, what: s32, userp: *void, socketp: *void) -> s32 #c_call;

curl_multi_timer_callback :: #type (m: *CURLM, timeout_ms: curl_long, userp: *void) -> s32 #c_call;

curl_multi_socket :: (m: *CURLM, s: curl_socket_t, running_handles: *s32) -> CURLMcode #foreign libcurl;

curl_multi_socket_action :: (m: *CURLM, s: curl_socket_t, ev_bitmask: s32, running_handles: *s32) -> CURLMcode #foreign libcurl;

curl_multi_socket_all :: (m: *CURLM, running_handles: *s32) -> CURLMcode #foreign libcurl;

curl_multi_timeout :: (m: *CURLM, timeout_ms: *curl_long) -> CURLMcode #foreign libcurl;

CURLMoption :: enum u32 {
    SOCKETFUNCTION              :: 20001;

    SOCKETDATA                  :: 10002;

    PIPELINING                  :: 3;

    TIMERFUNCTION               :: 20004;

    TIMERDATA                   :: 10005;

    MAXCONNECTS                 :: 6;

    MAX_HOST_CONNECTIONS        :: 7;

    MAX_PIPELINE_LENGTH         :: 8;

    CONTENT_LENGTH_PENALTY_SIZE :: 30009;

    CHUNK_LENGTH_PENALTY_SIZE   :: 30010;

    PIPELINING_SITE_BL          :: 10011;

    PIPELINING_SERVER_BL        :: 10012;

    MAX_TOTAL_CONNECTIONS       :: 13;

    PUSHFUNCTION                :: 20014;

    PUSHDATA                    :: 10015;

    MAX_CONCURRENT_STREAMS      :: 16;

    NETWORK_CHANGED             :: 17;

    NOTIFYFUNCTION              :: 20018;

    NOTIFYDATA                  :: 10019;

    RESOLVE_THREADS_MAX         :: 20;

    QUICK_EXIT                  :: 21;

    LASTENTRY                   :: 22;

    CURLMOPT_SOCKETFUNCTION              :: SOCKETFUNCTION;

    CURLMOPT_SOCKETDATA                  :: SOCKETDATA;

    CURLMOPT_PIPELINING                  :: PIPELINING;

    CURLMOPT_TIMERFUNCTION               :: TIMERFUNCTION;

    CURLMOPT_TIMERDATA                   :: TIMERDATA;

    CURLMOPT_MAXCONNECTS                 :: MAXCONNECTS;

    CURLMOPT_MAX_HOST_CONNECTIONS        :: MAX_HOST_CONNECTIONS;

    CURLMOPT_MAX_PIPELINE_LENGTH         :: MAX_PIPELINE_LENGTH;

    CURLMOPT_CONTENT_LENGTH_PENALTY_SIZE :: CONTENT_LENGTH_PENALTY_SIZE;

    CURLMOPT_CHUNK_LENGTH_PENALTY_SIZE   :: CHUNK_LENGTH_PENALTY_SIZE;

    CURLMOPT_PIPELINING_SITE_BL          :: PIPELINING_SITE_BL;

    CURLMOPT_PIPELINING_SERVER_BL        :: PIPELINING_SERVER_BL;

    CURLMOPT_MAX_TOTAL_CONNECTIONS       :: MAX_TOTAL_CONNECTIONS;

    CURLMOPT_PUSHFUNCTION                :: PUSHFUNCTION;

    CURLMOPT_PUSHDATA                    :: PUSHDATA;

    CURLMOPT_MAX_CONCURRENT_STREAMS      :: MAX_CONCURRENT_STREAMS;

    CURLMOPT_NETWORK_CHANGED             :: NETWORK_CHANGED;

    CURLMOPT_NOTIFYFUNCTION              :: NOTIFYFUNCTION;

    CURLMOPT_NOTIFYDATA                  :: NOTIFYDATA;

    CURLMOPT_RESOLVE_THREADS_MAX         :: RESOLVE_THREADS_MAX;

    CURLMOPT_QUICK_EXIT                  :: QUICK_EXIT;

    CURLMOPT_LASTENTRY                   :: LASTENTRY;
}

curl_multi_setopt :: (m: *CURLM, option: CURLMoption, __args: ..Any) -> CURLMcode #foreign libcurl;

curl_multi_assign :: (m: *CURLM, sockfd: curl_socket_t, sockp: *void) -> CURLMcode #foreign libcurl;

curl_multi_get_handles :: (m: *CURLM) -> **CURL #foreign libcurl;

CURLMinfo_offt :: enum u32 {
    NONE          :: 0;

    XFERS_CURRENT :: 1;

    XFERS_RUNNING :: 2;

    XFERS_PENDING :: 3;

    XFERS_DONE    :: 4;

    XFERS_ADDED   :: 5;

    LASTENTRY     :: 6;

    CURLMINFO_NONE          :: NONE;

    CURLMINFO_XFERS_CURRENT :: XFERS_CURRENT;

    CURLMINFO_XFERS_RUNNING :: XFERS_RUNNING;

    CURLMINFO_XFERS_PENDING :: XFERS_PENDING;

    CURLMINFO_XFERS_DONE    :: XFERS_DONE;

    CURLMINFO_XFERS_ADDED   :: XFERS_ADDED;

    CURLMINFO_LASTENTRY     :: LASTENTRY;
}

curl_multi_get_offt :: (m: *CURLM, info: CURLMinfo_offt, pvalue: *curl_off_t) -> CURLMcode #foreign libcurl;

curl_pushheaders :: struct {}

curl_pushheader_bynum :: (h: *curl_pushheaders, num: u64) -> *u8 #foreign libcurl;
curl_pushheader_byname :: (h: *curl_pushheaders, name: *u8) -> *u8 #foreign libcurl;

curl_push_callback :: #type (parent: *CURL, easy: *CURL, num_headers: u64, headers: *curl_pushheaders, userp: *void) -> s32 #c_call;

curl_multi_waitfds :: (m: *CURLM, ufds: *curl_waitfd, size: u32, fd_count: *u32) -> CURLMcode #foreign libcurl;

curl_notify_callback :: #type (m: *CURLM, notification: u32, easy: *CURL, user_data: *void) -> void #c_call;

curl_multi_notify_disable :: (m: *CURLM, notification: u32) -> CURLMcode #foreign libcurl;

curl_multi_notify_enable :: (m: *CURLM, notification: u32) -> CURLMcode #foreign libcurl;

CURLUcode :: enum u32 {
    OK                 :: 0;
    BAD_HANDLE         :: 1;
    BAD_PARTPOINTER    :: 2;
    MALFORMED_INPUT    :: 3;
    BAD_PORT_NUMBER    :: 4;
    UNSUPPORTED_SCHEME :: 5;
    URLDECODE          :: 6;
    OUT_OF_MEMORY      :: 7;
    USER_NOT_ALLOWED   :: 8;
    UNKNOWN_PART       :: 9;
    NO_SCHEME          :: 10;
    NO_USER            :: 11;
    NO_PASSWORD        :: 12;
    NO_OPTIONS         :: 13;
    NO_HOST            :: 14;
    NO_PORT            :: 15;
    NO_QUERY           :: 16;
    NO_FRAGMENT        :: 17;
    NO_ZONEID          :: 18;
    BAD_FILE_URL       :: 19;
    BAD_FRAGMENT       :: 20;
    BAD_HOSTNAME       :: 21;
    BAD_IPV6           :: 22;
    BAD_LOGIN          :: 23;
    BAD_PASSWORD       :: 24;
    BAD_PATH           :: 25;
    BAD_QUERY          :: 26;
    BAD_SCHEME         :: 27;
    BAD_SLASHES        :: 28;
    BAD_USER           :: 29;
    LACKS_IDN          :: 30;
    TOO_LARGE          :: 31;
    BACKSLASH          :: 32;
    LAST               :: 33;

    CURLUE_OK                 :: OK;
    CURLUE_BAD_HANDLE         :: BAD_HANDLE;
    CURLUE_BAD_PARTPOINTER    :: BAD_PARTPOINTER;
    CURLUE_MALFORMED_INPUT    :: MALFORMED_INPUT;
    CURLUE_BAD_PORT_NUMBER    :: BAD_PORT_NUMBER;
    CURLUE_UNSUPPORTED_SCHEME :: UNSUPPORTED_SCHEME;
    CURLUE_URLDECODE          :: URLDECODE;
    CURLUE_OUT_OF_MEMORY      :: OUT_OF_MEMORY;
    CURLUE_USER_NOT_ALLOWED   :: USER_NOT_ALLOWED;
    CURLUE_UNKNOWN_PART       :: UNKNOWN_PART;
    CURLUE_NO_SCHEME          :: NO_SCHEME;
    CURLUE_NO_USER            :: NO_USER;
    CURLUE_NO_PASSWORD        :: NO_PASSWORD;
    CURLUE_NO_OPTIONS         :: NO_OPTIONS;
    CURLUE_NO_HOST            :: NO_HOST;
    CURLUE_NO_PORT            :: NO_PORT;
    CURLUE_NO_QUERY           :: NO_QUERY;
    CURLUE_NO_FRAGMENT        :: NO_FRAGMENT;
    CURLUE_NO_ZONEID          :: NO_ZONEID;
    CURLUE_BAD_FILE_URL       :: BAD_FILE_URL;
    CURLUE_BAD_FRAGMENT       :: BAD_FRAGMENT;
    CURLUE_BAD_HOSTNAME       :: BAD_HOSTNAME;
    CURLUE_BAD_IPV6           :: BAD_IPV6;
    CURLUE_BAD_LOGIN          :: BAD_LOGIN;
    CURLUE_BAD_PASSWORD       :: BAD_PASSWORD;
    CURLUE_BAD_PATH           :: BAD_PATH;
    CURLUE_BAD_QUERY          :: BAD_QUERY;
    CURLUE_BAD_SCHEME         :: BAD_SCHEME;
    CURLUE_BAD_SLASHES        :: BAD_SLASHES;
    CURLUE_BAD_USER           :: BAD_USER;
    CURLUE_LACKS_IDN          :: LACKS_IDN;
    CURLUE_TOO_LARGE          :: TOO_LARGE;
    CURLUE_BACKSLASH          :: BACKSLASH;
    CURLUE_LAST               :: LAST;
}

CURLUPart :: enum u32 {
    URL      :: 0;
    SCHEME   :: 1;
    USER     :: 2;
    PASSWORD :: 3;
    OPTIONS  :: 4;
    HOST     :: 5;
    PORT     :: 6;
    PATH     :: 7;
    QUERY    :: 8;
    FRAGMENT :: 9;
    ZONEID   :: 10;

    CURLUPART_URL      :: URL;
    CURLUPART_SCHEME   :: SCHEME;
    CURLUPART_USER     :: USER;
    CURLUPART_PASSWORD :: PASSWORD;
    CURLUPART_OPTIONS  :: OPTIONS;
    CURLUPART_HOST     :: HOST;
    CURLUPART_PORT     :: PORT;
    CURLUPART_PATH     :: PATH;
    CURLUPART_QUERY    :: QUERY;
    CURLUPART_FRAGMENT :: FRAGMENT;
    CURLUPART_ZONEID   :: ZONEID;
}

Curl_URL :: struct {}
CURLU :: Curl_URL;

curl_url :: () -> *CURLU #foreign libcurl;

curl_url_cleanup :: (u: *CURLU) #foreign libcurl;

curl_url_dup :: (in: *CURLU) -> *CURLU #foreign libcurl;

curl_url_get :: (u: *CURLU, what: CURLUPart, part: **u8, flags: u32) -> CURLUcode #foreign libcurl;

curl_url_set :: (u: *CURLU, what: CURLUPart, part: *u8, flags: u32) -> CURLUcode #foreign libcurl;

curl_url_strerror :: (error: CURLUcode) -> *u8 #foreign libcurl;

curl_easytype :: enum u32 {
    LONG     :: 0;
    VALUES   :: 1;
    OFF_T    :: 2;
    OBJECT   :: 3;
    STRING   :: 4;
    SLIST    :: 5;
    CBPTR    :: 6;
    BLOB     :: 7;
    FUNCTION :: 8;

    CURLOT_LONG     :: LONG;
    CURLOT_VALUES   :: VALUES;
    CURLOT_OFF_T    :: OFF_T;
    CURLOT_OBJECT   :: OBJECT;
    CURLOT_STRING   :: STRING;
    CURLOT_SLIST    :: SLIST;
    CURLOT_CBPTR    :: CBPTR;
    CURLOT_BLOB     :: BLOB;
    CURLOT_FUNCTION :: FUNCTION;
}

curl_easyoption :: struct {
    name:  *u8;
    id:    CURLoption;
    type:  curl_easytype;
    flags: u32;

    #scope_module
    _:     [0] u8 #align 8; // Force curl_easyoption alignment to match the C/C++ equivalent
    #scope_export
}

curl_easy_option_by_name :: (name: *u8) -> *curl_easyoption #foreign libcurl;

curl_easy_option_by_id :: (id: CURLoption) -> *curl_easyoption #foreign libcurl;

curl_easy_option_next :: (prev: *curl_easyoption) -> *curl_easyoption #foreign libcurl;

curl_header :: struct {
    name:   *u8;
    value:  *u8;
    amount: u64;
    index:  u64;
    origin: u32;
    anchor: *void;
}

CURLHcode :: enum u32 {
    OK            :: 0;
    BADINDEX      :: 1;
    MISSING       :: 2;
    NOHEADERS     :: 3;
    NOREQUEST     :: 4;
    OUT_OF_MEMORY :: 5;
    BAD_ARGUMENT  :: 6;
    NOT_BUILT_IN  :: 7;

    CURLHE_OK            :: OK;
    CURLHE_BADINDEX      :: BADINDEX;
    CURLHE_MISSING       :: MISSING;
    CURLHE_NOHEADERS     :: NOHEADERS;
    CURLHE_NOREQUEST     :: NOREQUEST;
    CURLHE_OUT_OF_MEMORY :: OUT_OF_MEMORY;
    CURLHE_BAD_ARGUMENT  :: BAD_ARGUMENT;
    CURLHE_NOT_BUILT_IN  :: NOT_BUILT_IN;
}

curl_easy_header :: (curl: *CURL, name: *u8, nameindex: u64, origin: u32, request: s32, hout: **curl_header) -> CURLHcode #foreign libcurl;

curl_easy_nextheader :: (curl: *CURL, origin: u32, request: s32, prev: *curl_header) -> *curl_header #foreign libcurl;

curl_ws_frame :: struct {
    age:       s32;
    flags:     s32;
    offset:    curl_off_t;
    bytesleft: curl_off_t;
    len:       u64;
}

curl_ws_recv :: (curl: *CURL, buffer: *void, buflen: u64, recv: *u64, metap: **curl_ws_frame) -> CURLcode #foreign libcurl;

curl_ws_send :: (curl: *CURL, buffer_arg: *void, buflen: u64, sent: *u64, fragsize: curl_off_t, flags: u32) -> CURLcode #foreign libcurl;

curl_ws_start_frame :: (curl: *CURL, flags: u32, frame_len: curl_off_t) -> CURLcode #foreign libcurl;

curl_ws_meta :: (curl: *CURL) -> *curl_ws_frame #foreign libcurl;

curl_mprintf :: (format: *u8, __args: ..Any) -> s32 #foreign libcurl;
curl_mfprintf :: (fd: *void, format: *u8, __args: ..Any) -> s32 #foreign libcurl;
curl_msprintf :: (buffer: *u8, format: *u8, __args: ..Any) -> s32 #foreign libcurl;
curl_msnprintf :: (buffer: *u8, maxlength: u64, format: *u8, __args: ..Any) -> s32 #foreign libcurl;

curl_maprintf :: (format: *u8, __args: ..Any) -> *u8 #foreign libcurl;

CURLMsg_Enum :: union {
    whatever: *void;
    result:   CURLcode;
}

curl_fileinfo_Enum :: struct {
    time:   *u8;
    perm:   *u8;
    user:   *u8;
    group:  *u8;
    target: *u8;
}

#scope_file

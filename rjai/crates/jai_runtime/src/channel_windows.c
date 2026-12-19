// A single local named pipe admits one writer and carries one mapping offer.
// Calls are serialized, not thread-affine. PIPE_NOWAIT is used for synchronous
// polling only: no outstanding requests, borrowed buffers or cancellation race.
#include "channel.h"
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <aclapi.h>

// Private Win64 message, not part of the shared ring ABI.
typedef struct {
    LUID generation;
    int64_t extent;
} Offer;
C_ASSERT(sizeof(Offer) == 16 && sizeof(SIZE_T) == 8);

struct Channel {
    HANDLE pipe, mapping;
    uint8_t *view;
    Offer offer;
    BOOL listener, ready;
    // Absolute descriptor references this object's aligned token and ACL storage.
    SECURITY_DESCRIPTOR security;
    union {
        TOKEN_USER user;
        BYTE bytes[sizeof(TOKEN_USER) + SECURITY_MAX_SID_SIZE];
    } token;
    union {
        ACL acl;
        BYTE bytes[sizeof(ACL) + sizeof(ACCESS_ALLOWED_ACE) + SECURITY_MAX_SID_SIZE];
    } access;
};

static BOOL identify(Channel *c, LUID *logon) {
    HANDLE token;
    if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token))
        return FALSE;
    TOKEN_STATISTICS stats;
    DWORD size;
    BOOL ok = GetTokenInformation(token, TokenUser, &c->token, sizeof(c->token), &size) &&
              GetTokenInformation(token, TokenStatistics, &stats, sizeof(stats), &size);
    DWORD error = GetLastError();
    CloseHandle(token);
    if (!ok) {
        SetLastError(error);
        return FALSE;
    }
    *logon = stats.AuthenticationId;
    return TRUE;
}

// Scope discovery to this logon. Authorization is by user SID, not by
// knowledge of a name or by default owner (which can be a group).
static BOOL restrict_access(Channel *c, DWORD mask, SECURITY_ATTRIBUTES *sa) {
    PSID user = c->token.user.User.Sid;
    PACL acl = &c->access.acl;
    sa->nLength = sizeof(*sa);
    sa->lpSecurityDescriptor = &c->security;
    sa->bInheritHandle = FALSE;
    return InitializeAcl(acl, sizeof(c->access), ACL_REVISION) &&
           AddAccessAllowedAce(acl, ACL_REVISION, mask, user) &&
           InitializeSecurityDescriptor(&c->security, SECURITY_DESCRIPTOR_REVISION) &&
           SetSecurityDescriptorOwner(&c->security, user, FALSE) &&
           SetSecurityDescriptorDacl(&c->security, TRUE, acl, FALSE);
}

// Check the opened object, never a second lookup by name. Includes the
// case where an offer outlives its sender and the section name is reused.
static BOOL same_owner(Channel *c, HANDLE object) {
    PSECURITY_DESCRIPTOR sd;
    PSID owner;
    DWORD error = GetSecurityInfo(object, SE_KERNEL_OBJECT, OWNER_SECURITY_INFORMATION, &owner,
                                  NULL, NULL, NULL, &sd);
    if (error == ERROR_SUCCESS) {
        if (!owner || !EqualSid(owner, c->token.user.User.Sid))
            error = ERROR_ACCESS_DENIED;
        LocalFree(sd);
    }
    if (error != ERROR_SUCCESS)
        SetLastError(error);
    return error == ERROR_SUCCESS;
}

static WCHAR *hex(WCHAR *out, const void *data, SIZE_T length) {
    const BYTE *p = data;
    static const WCHAR digits[] = L"0123456789abcdef";
    for (SIZE_T i = 0; i < length; ++i) {
        *out++ = digits[p[i] >> 4];
        *out++ = digits[p[i] & 15];
    }
    *out = 0;
    return out;
}

static void disconnect(Channel *c) {
    if (c->pipe != INVALID_HANDLE_VALUE && c->listener)
        DisconnectNamedPipe(c->pipe);
    if (c->view)
        UnmapViewOfFile(c->view);
    if (c->mapping)
        CloseHandle(c->mapping);
    c->view = NULL;
    c->mapping = NULL;
    c->ready = FALSE;
}

void jai_channel_reset(Channel *listener) {
    DWORD error = GetLastError();
    disconnect(listener);
    // DisconnectNamedPipe leaves this instance unavailable to CreateFile.
    // The first nonblocking connect reopens it for the next writer. Do it
    // before reporting EOF; the normal step still checks for acceptance.
    ConnectNamedPipe(listener->pipe, NULL);
    SetLastError(error);
}

void jai_channel_close(Channel *c) {
    if (!c)
        return;
    DWORD error = GetLastError();
    disconnect(c);
    if (c->pipe != INVALID_HANDLE_VALUE)
        CloseHandle(c->pipe);
    HeapFree(GetProcessHeap(), 0, c);
    SetLastError(error);
}

static Channel *open_channel(const uint8_t *name, int64_t count, int64_t extent, BOOL listener) {
    if (!name || count < 1 || count > 80 || (listener && extent <= 0)) {
        SetLastError(ERROR_INVALID_PARAMETER);
        return NULL;
    }
    Channel *c = HeapAlloc(GetProcessHeap(), HEAP_ZERO_MEMORY, sizeof(*c));
    if (!c) {
        SetLastError(ERROR_NOT_ENOUGH_MEMORY);
        return NULL;
    }
    c->pipe = INVALID_HANDLE_VALUE;
    c->listener = listener;
    c->offer.extent = extent;
    LUID logon;
#define PIPE_PREFIX L"\\\\.\\pipe\\rjai.channel.1."
    WCHAR path[sizeof(PIPE_PREFIX) / sizeof(WCHAR) + 2 * (sizeof(logon) + 80)] = PIPE_PREFIX;
    WCHAR *suffix = path + sizeof(PIPE_PREFIX) / sizeof(WCHAR) - 1;
    DWORD mode = PIPE_READMODE_MESSAGE | PIPE_NOWAIT;
    if (!identify(c, &logon))
        goto fail;
    hex(hex(suffix, &logon, sizeof(logon)), name, (SIZE_T)count);
    if (listener) {
        SECURITY_ATTRIBUTES sa;
        if (!restrict_access(c, FILE_GENERIC_READ | FILE_WRITE_ATTRIBUTES, &sa))
            goto fail;
        c->pipe = CreateNamedPipeW(path, PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                                   mode | PIPE_TYPE_MESSAGE | PIPE_REJECT_REMOTE_CLIENTS, 1,
                                   sizeof(Offer), 0, 0, &sa);
        if (c->pipe == INVALID_HANDLE_VALUE)
            goto fail;
    } else {
        // Never allow a pre-existing endpoint to impersonate our caller.
        c->pipe = CreateFileW(path, GENERIC_READ | FILE_WRITE_ATTRIBUTES, 0, NULL, OPEN_EXISTING,
                              SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS, NULL);
        if (c->pipe == INVALID_HANDLE_VALUE || !same_owner(c, c->pipe) ||
            !SetNamedPipeHandleState(c->pipe, &mode, NULL, NULL))
            goto fail;
    }
    return c;
fail:
    jai_channel_close(c);
    return NULL;
}

Channel *jai_channel_listen(const uint8_t *name, int64_t count, int64_t extent) {
    return open_channel(name, count, extent, TRUE);
}

Channel *jai_channel_connect(const uint8_t *name, int64_t count) {
    return open_channel(name, count, 0, FALSE);
}

static BOOL map_offer(Channel *c) {
    // The generation is unique until reboot, not a secret. Never attach a
    // listener to an existing section; never accept an arbitrary path.
    if (c->listener && !AllocateLocallyUniqueId(&c->offer.generation))
        return FALSE;
#define MAP_PREFIX L"Local\\rjai.channel.1."
    WCHAR path[sizeof(MAP_PREFIX) / sizeof(WCHAR) + 2 * sizeof(LUID)] = MAP_PREFIX;
    hex(path + sizeof(MAP_PREFIX) / sizeof(WCHAR) - 1, &c->offer.generation, sizeof(LUID));
    DWORD rights = FILE_MAP_WRITE | FILE_MAP_READ | READ_CONTROL;
    SIZE_T size = (SIZE_T)c->offer.extent;
    if (c->listener) {
        SECURITY_ATTRIBUTES sa;
        if (!restrict_access(c, rights, &sa))
            return FALSE;
        SetLastError(ERROR_SUCCESS);
        c->mapping = CreateFileMappingW(INVALID_HANDLE_VALUE, &sa, PAGE_READWRITE,
                                        (DWORD)(size >> 32), (DWORD)size, path);
        if (!c->mapping || GetLastError() == ERROR_ALREADY_EXISTS)
            return FALSE;
    } else {
        c->mapping = OpenFileMappingW(rights, FALSE, path);
        if (!c->mapping || !same_owner(c, c->mapping))
            return FALSE;
    }
    c->view = MapViewOfFile(c->mapping, FILE_MAP_WRITE | FILE_MAP_READ, 0, 0, size);
    return c->view != NULL;
}

int32_t jai_channel_alive(Channel *c) {
    // Neither end expects further messages after READY. Unexpected input is
    // not proof of liveness: a closed pipe can still hold unread bytes.
    DWORD available;
    if (!PeekNamedPipe(c->pipe, NULL, 0, NULL, &available, NULL))
        return 0;
    if (available && (c->listener || c->ready)) {
        SetLastError(ERROR_INVALID_DATA);
        return 0;
    }
    return 1;
}

int32_t jai_channel_step(Channel *c, uint8_t **address, int64_t *extent) {
    DWORD bytes;
    if (!c->ready && c->listener) {
        if (!c->view) {
            // After Disconnect, nonzero means listening again, not accepted.
            if (ConnectNamedPipe(c->pipe, NULL))
                return CHANNEL_WAIT;
            DWORD error = GetLastError();
            if (error == ERROR_PIPE_LISTENING)
                return CHANNEL_WAIT;
            if (error != ERROR_PIPE_CONNECTED || !map_offer(c))
                return CHANNEL_ERROR;
            *address = c->view;
            *extent = c->offer.extent;
            return CHANNEL_INIT;
        }
        if (!WriteFile(c->pipe, &c->offer, sizeof(Offer), &bytes, NULL))
            return CHANNEL_ERROR;
        if (!bytes)
            return CHANNEL_WAIT;
        if (bytes != sizeof(Offer)) {
            SetLastError(ERROR_WRITE_FAULT);
            return CHANNEL_ERROR;
        }
    } else if (!c->ready) {
        if (!ReadFile(c->pipe, &c->offer, sizeof(Offer), &bytes, NULL)) {
            if (GetLastError() == ERROR_NO_DATA && jai_channel_alive(c))
                return CHANNEL_WAIT;
            return CHANNEL_ERROR;
        }
        if (bytes != sizeof(Offer) || c->offer.extent <= 0) {
            SetLastError(ERROR_INVALID_DATA);
            return CHANNEL_ERROR;
        }
        if (!map_offer(c))
            return CHANNEL_ERROR;
    }
    // Even disconnected peers can have outstanding loans into this view.
    c->ready = TRUE;
    *address = c->view;
    *extent = c->offer.extent;
    return CHANNEL_READY;
}

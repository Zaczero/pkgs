#define _GNU_SOURCE

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int (*next_open)(const char *, int, ...);
static int (*next_close)(int);
static ssize_t (*next_write)(int, const void *, size_t);
static int (*next_fchmod)(int, mode_t);
static int (*next_rename)(const char *, const char *);
static int (*next_unlink)(const char *);

static char current_fault[64];
static char hit_path[4096];
static char temporary_paths_path[4096];
static int initialized;
static int temporary_fd = -1;
static int temporary_write_step;
static int recently_closed_fd = -1;
static int detect_duplicate_close;
static int injected_collision;

static const char *path_basename(const char *path) {
    const char *slash = strrchr(path, '/');
    return slash ? slash + 1 : path;
}

static int is_temporary_path(const char *path) {
    return strstr(path, ".jai-bindings-") != NULL;
}

static void select_fault_for_destination(const char *path) {
    const char *base = path_basename(path);
    if (strncmp(base, "fault-", 6) != 0)
        return;

    const char *name = base + 6;
    const char *end = strstr(name, "-target.jai");
    if (!end)
        end = strstr(name, ".jai");
    if (!end)
        return;

    size_t length = (size_t)(end - name);
    if (length >= sizeof(current_fault))
        return;
    memcpy(current_fault, name, length);
    current_fault[length] = '\0';
}

static void mark_hit(char event) {
    int original_error = errno;
    if (!hit_path[0] || !next_open || !next_write || !next_close) {
        errno = original_error;
        return;
    }

    int fd = next_open(hit_path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    if (fd < 0) {
        errno = original_error;
        return;
    }
    char record[2] = {event, '\n'};
    next_write(fd, record, sizeof(record));
    next_close(fd);
    errno = original_error;
}

static void record_temporary_path(const char *path) {
    if (!temporary_paths_path[0] || !next_open || !next_write || !next_close)
        return;

    int original_error = errno;
    int fd = next_open(
        temporary_paths_path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600
    );
    if (fd >= 0) {
        size_t count = strlen(path);
        next_write(fd, path, count);
        next_write(fd, "\n", 1);
        next_close(fd);
    }
    errno = original_error;
}

static void initialize(void) {
    if (initialized)
        return;
    initialized = 1;

    next_open = dlsym(RTLD_NEXT, "open");
    next_close = dlsym(RTLD_NEXT, "close");
    next_write = dlsym(RTLD_NEXT, "write");
    next_fchmod = dlsym(RTLD_NEXT, "fchmod");
    next_rename = dlsym(RTLD_NEXT, "rename");
    next_unlink = dlsym(RTLD_NEXT, "unlink");

    const char *fault = getenv("JAI_OUTPUT_FAULT");
    if (fault)
        snprintf(current_fault, sizeof(current_fault), "%s", fault);
    const char *marker = getenv("JAI_OUTPUT_HIT");
    if (marker)
        snprintf(hit_path, sizeof(hit_path), "%s", marker);
    const char *temporary_paths = getenv("JAI_OUTPUT_TEMP_PATHS");
    if (temporary_paths)
        snprintf(temporary_paths_path, sizeof(temporary_paths_path), "%s", temporary_paths);

    const char *test_umask = getenv("JAI_OUTPUT_TEST_UMASK");
    if (test_umask) {
        char *end = NULL;
        unsigned long value = strtoul(test_umask, &end, 8);
        if (end && *end == '\0')
            umask((mode_t)value);
    }
}

__attribute__((constructor)) static void initialize_interposer(void) {
    initialize();
}

int open(const char *path, int flags, ...) {
    initialize();
    if (!next_open) {
        errno = ENOSYS;
        return -1;
    }

    select_fault_for_destination(path);
    int is_temporary = is_temporary_path(path);
    int exclusive_temporary = is_temporary && (flags & O_CREAT) && (flags & O_EXCL);
    if (exclusive_temporary)
        record_temporary_path(path);

    if (!is_temporary && strcmp(current_fault, "open-destination") == 0
        && strncmp(path_basename(path), "fault-", 6) == 0) {
        mark_hit('D');
        errno = EACCES;
        return -1;
    }
    if (is_temporary && strcmp(current_fault, "open-temp") == 0) {
        mark_hit('O');
        errno = ENOSPC;
        return -1;
    }
    if (exclusive_temporary && strcmp(current_fault, "publish-churn") == 0
        && !injected_collision) {
        injected_collision = 1;
        int collision_fd = next_open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (collision_fd >= 0) {
            static const char collision_contents[] = "preserve this collision\n";
            next_write(collision_fd, collision_contents, sizeof(collision_contents) - 1);
            next_close(collision_fd);
        }
        mark_hit('E');
        errno = EEXIST;
        return -1;
    }

    int has_mode = (flags & O_CREAT) != 0;
#ifdef O_TMPFILE
    has_mode = has_mode || (flags & O_TMPFILE) == O_TMPFILE;
#endif
    int fd;
    if (has_mode) {
        va_list args;
        va_start(args, flags);
        mode_t mode = (mode_t)va_arg(args, int);
        va_end(args);
        fd = next_open(path, flags, mode);
    } else {
        fd = next_open(path, flags);
    }

    if (fd >= 0) {
        if (detect_duplicate_close && fd == recently_closed_fd)
            detect_duplicate_close = 0;
        if (exclusive_temporary) {
            temporary_fd = fd;
            temporary_write_step = 0;
            mark_hit('T');
        }
    } else if (exclusive_temporary && errno == EEXIST) {
        int error = errno;
        mark_hit('E');
        errno = error;
    }
    return fd;
}

ssize_t write(int fd, const void *buffer, size_t count) {
    initialize();
    if (!next_write) {
        errno = ENOSYS;
        return -1;
    }
    if (fd != temporary_fd)
        return next_write(fd, buffer, count);

    if ((strcmp(current_fault, "write-error") == 0
         || strcmp(current_fault, "write-unlink") == 0)
        && temporary_write_step == 0) {
        temporary_write_step = 1;
        if (count < 2) {
            mark_hit('S');
            errno = EIO;
            return -1;
        }
        size_t short_count = count / 2;
        ssize_t written = next_write(fd, buffer, short_count);
        if (written > 0 && (size_t)written < count)
            mark_hit('S');
        return written;
    }
    if ((strcmp(current_fault, "write-error") == 0
         || strcmp(current_fault, "write-unlink") == 0)
        && temporary_write_step == 1) {
        temporary_write_step = 2;
        mark_hit('W');
        errno = ENOSPC;
        return -1;
    }
    if (strcmp(current_fault, "write-zero") == 0 && temporary_write_step == 0) {
        temporary_write_step = 1;
        mark_hit('Z');
        return 0;
    }
    if (strcmp(current_fault, "write-eintr") == 0 && temporary_write_step == 0) {
        temporary_write_step = 1;
        mark_hit('I');
        errno = EINTR;
        return -1;
    }
    return next_write(fd, buffer, count);
}

int fchmod(int fd, mode_t mode) {
    initialize();
    if (fd == temporary_fd && strcmp(current_fault, "fchmod") == 0) {
        mark_hit('F');
        errno = EPERM;
        return -1;
    }
    if (!next_fchmod) {
        errno = ENOSYS;
        return -1;
    }
    return next_fchmod(fd, mode);
}

int close(int fd) {
    initialize();
    if (!next_close) {
        errno = ENOSYS;
        return -1;
    }
    if (detect_duplicate_close && fd == recently_closed_fd) {
        detect_duplicate_close = 0;
        mark_hit('X');
        return next_close(fd);
    }
    if (fd == temporary_fd) {
        temporary_fd = -1;
        if (strcmp(current_fault, "close") == 0) {
            int result = next_close(fd);
            recently_closed_fd = fd;
            detect_duplicate_close = 1;
            mark_hit('C');
            if (result == 0) {
                errno = EIO;
                return -1;
            }
            return result;
        }
    }
    return next_close(fd);
}

int rename(const char *old_path, const char *new_path) {
    initialize();
    if (is_temporary_path(old_path) && strstr(current_fault, "rename")) {
        mark_hit('R');
        if (strcmp(current_fault, "rename-committed") == 0 && next_rename) {
            if (next_rename(old_path, new_path) != 0)
                return -1;
            errno = EIO;
            return -1;
        }
        errno = EIO;
        return -1;
    }
    if (!next_rename) {
        errno = ENOSYS;
        return -1;
    }
    return next_rename(old_path, new_path);
}

int unlink(const char *path) {
    initialize();
    if (is_temporary_path(path) && strcmp(current_fault, "write-unlink") == 0) {
        mark_hit('U');
        errno = EACCES;
        return -1;
    }
    if (!next_unlink) {
        errno = ENOSYS;
        return -1;
    }
    return next_unlink(path);
}

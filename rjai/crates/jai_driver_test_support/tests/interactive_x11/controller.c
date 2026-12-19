#define _GNU_SOURCE
#include <X11/Xatom.h>
#include <X11/Xlib.h>
#include <X11/Xutil.h>
#include <X11/keysym.h>
#include <X11/extensions/XTest.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/wait.h>
#include <sys/syscall.h>
#include <unistd.h>

enum {
    DEADLINE_MS = 2500,
    OVERALL_DEADLINE_MS = 12000,
    WIDTH = 160,
    HEIGHT = 120,
    DRAG_STEPS = 5,
};
static pid_t app_pid = -1;
static int app_pidfd = -1;
static long long overall_deadline;

static long long now_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) abort();
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void reap_application(int terminate) {
    if (app_pid <= 0) return;
    pid_t pid = app_pid;
    int killed = 0;
    if (terminate && kill(pid, SIGKILL) == 0) {
        killed = 1;
    }
    int status = 0;
    pid_t result;
    do {
        result = waitpid(pid, &status, 0);
    } while (result < 0 && errno == EINTR);
    app_pid = -1;
    if (app_pidfd >= 0) close(app_pidfd);
    app_pidfd = -1;
    printf("APP_REAPED|pid=%ld|killed=%d|waited=%d|status=%d\n",
           (long)pid, killed, result == pid,
           result == pid && WIFEXITED(status) ? WEXITSTATUS(status) :
           result == pid && WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1);
    fflush(stdout);
}

static void fail_step(const char *step) {
    printf("STEP_TIMEOUT|%s\n", step);
    fflush(stdout);
    reap_application(1);
    exit(2);
}

static int wait_event(Display *display, const char *step, long long deadline) {
    for (;;) {
        long long limit = deadline < overall_deadline ? deadline : overall_deadline;
        int remaining = (int)(limit - now_ms());
        if (remaining <= 0) fail_step(step);
        if (XPending(display) != 0) return 1;
        struct pollfd fd = { ConnectionNumber(display), POLLIN, 0 };
        int result = poll(&fd, 1, remaining);
        if (result == 0) fail_step(step);
        if (result < 0) {
            if (errno == EINTR) continue;
            fail_step("wait-x11-poll");
        }
    }
}

static int wait_application_or_x_event(Display *display, const char *step,
                                       long long deadline) {
    struct pollfd descriptors[] = {
        { ConnectionNumber(display), POLLIN, 0 },
        { app_pidfd, POLLIN, 0 },
    };
    for (;;) {
        long long limit = deadline < overall_deadline ? deadline : overall_deadline;
        int remaining = (int)(limit - now_ms());
        if (remaining <= 0) fail_step(step);
        int result = poll(descriptors, 2, remaining);
        if (result == 0) fail_step(step);
        if (result < 0) {
            if (errno == EINTR) continue;
            fail_step("wait-application-poll");
        }
        if ((descriptors[0].revents | descriptors[1].revents) & POLLNVAL)
            fail_step("wait-invalid-descriptor");
        if (descriptors[1].revents & (POLLIN | POLLHUP | POLLERR)) return 1;
        if (descriptors[0].revents & (POLLIN | POLLHUP | POLLERR)) return 0;
    }
}

static Window find_title(Display *display, Window parent, const char *title) {
    Window root, returned_parent, *children = NULL;
    unsigned int count = 0;
    if (!XQueryTree(display, parent, &root, &returned_parent, &children, &count))
        return None;
    Window found = None;
    for (unsigned int i = 0; i < count && found == None; ++i) {
        char *name = NULL;
        if (XFetchName(display, children[i], &name) && name) {
            if (strcmp(name, title) == 0) found = children[i];
            XFree(name);
        }
        if (found == None) found = find_title(display, children[i], title);
    }
    if (children) XFree(children);
    return found;
}

static unsigned long pixel(Display *display, Window window, int x, int y) {
    XImage *image = XGetImage(display, window, x, y, 1, 1, AllPlanes, ZPixmap);
    if (!image) return ~0UL;
    unsigned long result = XGetPixel(image, 0, 0);
    XDestroyImage(image);
    return result;
}

typedef struct {
    int frame;
    int value;
    int moves;
    int releases;
} ControlState;

static int control_state(Display *display, Window window, Atom atom,
                         ControlState *state) {
    Atom actual_type = None;
    int actual_format = 0;
    unsigned long count = 0, remaining = 0;
    unsigned char *property = NULL;
    int result = XGetWindowProperty(display, window, atom, 0, 32, False,
                                    XA_STRING, &actual_type, &actual_format,
                                    &count, &remaining, &property);
    char text[129];
    if (result != Success || actual_type != XA_STRING || actual_format != 8 ||
        !property || count >= sizeof(text) || remaining != 0) {
        if (property) XFree(property);
        return 0;
    }
    memcpy(text, property, count);
    text[count] = '\0';
    XFree(property);
    int parsed = sscanf(text,
                        "frame=%d;value=%d;moves=%d;released=%d",
                        &state->frame, &state->value, &state->moves,
                        &state->releases);
    return parsed == 4;
}

static ControlState wait_for_control_state(Display *display, Window window,
                                           Atom atom, int after_frame,
                                           int require_release,
                                           const char *step,
                                           long long deadline) {
    for (;;) {
        ControlState state;
        if (control_state(display, window, atom, &state) &&
            state.frame > after_frame &&
            (!require_release || state.releases > 0))
            return state;
        wait_event(display, step, deadline);
        XEvent event;
        XNextEvent(display, &event);
    }
}

static Window pointer_child(Display *display, Window root) {
    Window root_return, child_return;
    int root_x, root_y, window_x, window_y;
    unsigned int state;
    if (!XQueryPointer(display, root, &root_return, &child_return,
                       &root_x, &root_y, &window_x, &window_y, &state))
        fail_step("query-pointer");
    return child_return;
}

static void fake_motion_in_window(Display *display, Window window,
                                  int local_x, int local_y) {
    Window child;
    int root_x, root_y;
    if (!XTranslateCoordinates(display, window, DefaultRootWindow(display),
                               local_x, local_y, &root_x, &root_y, &child))
        fail_step("translate-drag-coordinate");
    if (!XTestFakeMotionEvent(display, DefaultScreen(display), root_x, root_y,
                              CurrentTime))
        fail_step("xtest-drag-motion");
    XSync(display, False);
}

static void drag_window(Display *display, Window window, Window expected_child,
                        int *steps) {
    const int start_x = 28, end_x = 192, y = 60;
    fake_motion_in_window(display, window, start_x, y);
    if (pointer_child(display, DefaultRootWindow(display)) != expected_child)
        fail_step("drag-start-window");
    if (!XTestFakeButtonEvent(display, 1, True, CurrentTime))
        fail_step("xtest-button-press");
    XSync(display, False);
    for (int step = 1; step <= DRAG_STEPS; ++step) {
        int x = start_x + ((end_x - start_x) * step) / DRAG_STEPS;
        fake_motion_in_window(display, window, x, y);
        if (pointer_child(display, DefaultRootWindow(display)) != expected_child)
            fail_step("drag-motion-window");
    }
    if (!XTestFakeButtonEvent(display, 1, False, CurrentTime))
        fail_step("xtest-button-release");
    XSync(display, False);
    *steps = DRAG_STEPS;
}

static void send_space(Display *display, KeyCode code) {
    if (!XTestFakeKeyEvent(display, code, True, CurrentTime) ||
        !XTestFakeKeyEvent(display, code, False, CurrentTime))
        fail_step("xtest-inject");
    XSync(display, False);
    puts("KEY_ACK|key=space|server_round_trip=1");
}

static void send_escape(Display *display) {
    KeyCode code = XKeysymToKeycode(display, XK_Escape);
    if (!code || !XTestFakeKeyEvent(display, code, True, CurrentTime) ||
        !XTestFakeKeyEvent(display, code, False, CurrentTime))
        fail_step("xtest-escape");
    XSync(display, False);
    puts("SDL_KEY_INJECTED|Escape");
}

static void send_window_close(Display *display, Window window) {
    Atom protocol = XInternAtom(display, "WM_PROTOCOLS", False);
    Atom delete = XInternAtom(display, "WM_DELETE_WINDOW", False);
    XEvent close = {0};
    close.xclient.type = ClientMessage;
    close.xclient.window = window;
    close.xclient.message_type = protocol;
    close.xclient.format = 32;
    close.xclient.data.l[0] = (long)delete;
    close.xclient.data.l[1] = CurrentTime;
    if (!XSendEvent(display, window, False, NoEventMask, &close))
        fail_step("wm-delete-send");
    XSync(display, False);
    puts("SDL_QUIT_INJECTED|WM_DELETE_WINDOW");
}

static void draw_pattern(Display *display, Window window, int toggled) {
    GC gc = DefaultGC(display, 0);
    XSetForeground(display, gc, 0x202020);
    XFillRectangle(display, window, gc, 0, 0, WIDTH, HEIGHT);
    XSetForeground(display, gc, toggled ? 0x0033cc : 0xcc3300);
    XFillRectangle(display, window, gc, 0, 0, WIDTH / 2, HEIGHT);
    XSetForeground(display, gc, 0x22aa44);
    XFillRectangle(display, window, gc, WIDTH / 2, 0, WIDTH / 2, HEIGHT);
}

static int fixture(const char *title) {
    Display *display = XOpenDisplay(NULL);
    if (!display) return 10;
    Window root = DefaultRootWindow(display);
    Window window = XCreateSimpleWindow(display, root, 30, 30, WIDTH, HEIGHT, 0,
                                        BlackPixel(display, 0), 0);
    XStoreName(display, window, title);
    Atom protocol = XInternAtom(display, "WM_DELETE_WINDOW", False);
    Atom protocols[] = { protocol };
    XSetWMProtocols(display, window, protocols, 1);
    Atom continue_atom = XInternAtom(display, "_ORACLE_CONTINUE", False);
    XSelectInput(display, window, ExposureMask | KeyPressMask | StructureNotifyMask |
                                      PropertyChangeMask);
    XSync(display, False);
    XFlush(display);
    int toggled = 0;
    int premap_keys = 0;
    for (;;) {
        XEvent event;
        XNextEvent(display, &event);
        if (event.type == PropertyNotify && event.xproperty.atom == continue_atom) break;
        if (event.type == KeyPress &&
            XLookupKeysym(&event.xkey, 0) == XK_space) {
            ++premap_keys;
            toggled = !toggled;
        }
    }
    printf("APP_PREMAP_KEY_COUNT|count=%d\n", premap_keys);
    fflush(stdout);
    XMapWindow(display, window);
    XFlush(display);
    for (;;) {
        XEvent event;
        XNextEvent(display, &event);
        if (event.type == Expose) {
            draw_pattern(display, window, toggled);
            XFlush(display);
        } else if (event.type == KeyPress && XLookupKeysym(&event.xkey, 0) == XK_space) {
            toggled = !toggled;
            XClearArea(display, window, 0, 0, WIDTH, HEIGHT, True);
        } else if (event.type == ClientMessage &&
                   (Atom)event.xclient.data.l[0] == protocol) {
            XDestroyWindow(display, window);
            XCloseDisplay(display);
            return 0;
        }
    }
}

static int run(const char *mode, const char *title) {
    Display *display = XOpenDisplay(NULL);
    if (!display) return 11;
    Window root = DefaultRootWindow(display);
    overall_deadline = now_ms() + OVERALL_DEADLINE_MS;
    XSelectInput(display, root, SubstructureNotifyMask);
    XSync(display, False);
    int event_base, error_base, major, minor;
    if (!XTestQueryExtension(display, &event_base, &error_base, &major, &minor))
        fail_step("xtest-extension");

    pid_t child = fork();
    if (child == 0) {
        execl("/proc/self/exe", "interactive_x11", "--fixture", title, (char *)NULL);
        _exit(127);
    }
    if (child < 0) return 12;
    app_pid = child;
    long long deadline = now_ms() + DEADLINE_MS;
    Window window = None;
    while (window == None) {
        window = find_title(display, root,
                            strcmp(mode, "wrong-title") == 0 ? "not-the-title" : title);
        if (window != None) break;
        wait_event(display, "find-window", deadline);
        XEvent event;
        XNextEvent(display, &event);
        if (event.type == CreateNotify) {
            XSelectInput(display, event.xcreatewindow.window,
                         PropertyChangeMask | ExposureMask | StructureNotifyMask);
            XSync(display, False);
        }
    }
    if (strcmp(mode, "wrong-title") == 0) fail_step("find-window");
    printf("WINDOW_FOUND|title=%s|window=%lu\n", title, window);
    XSelectInput(display, window, PropertyChangeMask | ExposureMask | StructureNotifyMask);
    XSync(display, False);

    KeyCode code = XKeysymToKeycode(display, XK_space);
    /* The fixture window exists but is unmapped; this acknowledged event must
       not be delivered to it or mutate its initial rendered state. */
    send_space(display, code);
    Atom continue_atom = XInternAtom(display, "_ORACLE_CONTINUE", False);
    unsigned char ready = 1;
    XChangeProperty(display, window, continue_atom, XA_INTEGER, 8, PropModeReplace, &ready, 1);
    XSync(display, False);
    deadline = now_ms() + DEADLINE_MS;
    int mapped = 0;
    while (!mapped) {
        wait_event(display, "map-window", deadline);
        XEvent event;
        XNextEvent(display, &event);
        mapped = event.type == MapNotify && event.xmap.window == window;
    }
    puts("MAP_NOTIFY|window=viewable");
    int exposed = 0;
    while (!exposed) {
        wait_event(display, "initial-expose", deadline);
        XEvent event;
        XNextEvent(display, &event);
        exposed = event.type == Expose && event.xexpose.window == window;
    }
    puts("EXPOSE|initial=1");
    XSetInputFocus(display, window, RevertToParent, CurrentTime);
    XSync(display, False);
    while (XPending(display)) { XEvent event; XNextEvent(display, &event); }
    XSync(display, False);
    unsigned long before = pixel(display, window, 10, 10);
    unsigned long unchanged = pixel(display, window, 100, 10);
    if (before != 0xcc3300UL || unchanged != 0x22aa44UL)
        fail_step("premap-key-consumption");
    puts("PREMAP_KEY_ACK|consumed=0|initial_pixel=red");
    send_space(display, code);
    deadline = now_ms() + DEADLINE_MS;
    unsigned long after = before;
    while (after == before) {
        wait_event(display, "rendered-key-change", deadline);
        XEvent event;
        XNextEvent(display, &event);
        if (event.type != Expose || event.xexpose.window != window) continue;
        XSync(display, False);
        after = pixel(display, window, 10, 10);
        if (after == ~0UL) fail_step("capture-window-pixels");
    }
    unsigned long unchanged_after = pixel(display, window, 100, 10);
    if (after != 0x0033ccUL || unchanged_after != unchanged)
        fail_step("rendered-pattern");
    printf("PIXEL_CHANGED|before=%lu|after=%lu|control=%lu\n",
           before, after, unchanged_after);

    Atom delete = XInternAtom(display, "WM_DELETE_WINDOW", False);
    XEvent close = {0};
    close.xclient.type = ClientMessage;
    close.xclient.window = window;
    close.xclient.message_type = XInternAtom(display, "WM_PROTOCOLS", False);
    close.xclient.format = 32;
    close.xclient.data.l[0] = (long)delete;
    close.xclient.data.l[1] = CurrentTime;
    deadline = now_ms() + DEADLINE_MS;
    if (!XSendEvent(display, window, False, NoEventMask, &close)) fail_step("wm-delete-send");
    XSync(display, False);
    puts("WM_DELETE_ACK|server_round_trip=1");
    int status = 0;
    while (waitpid(child, &status, WNOHANG) == 0) {
        int remaining = (int)(deadline - now_ms());
        if (remaining <= 0) fail_step("application-exit");
        struct pollfd fd = { ConnectionNumber(display), POLLIN, 0 };
        (void)poll(&fd, 1, remaining);
        while (XPending(display)) {
            XEvent event;
            XNextEvent(display, &event);
        }
    }
    printf("APP_EXIT|status=%d\n", WIFEXITED(status) ? WEXITSTATUS(status) : 128);
    app_pid = -1;
    XCloseDisplay(display);
    return WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 3;
}

static int wait_for_application_exit(Display *display, const char *step,
                                     long long deadline) {
    for (;;) {
        int status = 0;
        pid_t result = waitpid(app_pid, &status, WNOHANG);
        if (result == app_pid) {
            pid_t pid = app_pid;
            app_pid = -1;
            if (app_pidfd >= 0) close(app_pidfd);
            app_pidfd = -1;
            int exit_status = WIFEXITED(status) ? WEXITSTATUS(status) :
                              WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1;
            printf("APP_EXIT|status=%d\n", exit_status);
            printf("APP_REAPED|pid=%ld|killed=0|waited=1|status=%d\n",
                   (long)pid, exit_status);
            fflush(stdout);
            return exit_status;
        }
        if (result < 0 && errno != EINTR) fail_step("wait-application");
        if (!wait_application_or_x_event(display, step, deadline)) {
            XEvent ignored;
            XNextEvent(display, &ignored);
        }
    }
}

#ifdef JAI_SNAKE_PLAYFIELD
#include "snake_playfield.h"
#endif

static int run_application(const char *executable, const char *title,
                           const char *event, int argc, char **argv) {
    Display *display = XOpenDisplay(NULL);
    if (!display) {
        fputs("APP_CONTROLLER_NO_DISPLAY\n", stderr);
        return 13;
    }
    Window root = DefaultRootWindow(display);
    overall_deadline = now_ms() + OVERALL_DEADLINE_MS;
    XSelectInput(display, root, SubstructureNotifyMask);
    XSync(display, False);
    int event_base, error_base, major, minor;
    if (!XTestQueryExtension(display, &event_base, &error_base, &major, &minor)) {
        XCloseDisplay(display);
        fail_step("xtest-extension");
    }

    int extra_arguments = argc - 5;
    char **application_arguments =
        calloc((size_t)extra_arguments + 2, sizeof(*application_arguments));
    if (!application_arguments) {
        XCloseDisplay(display);
        fputs("APP_CONTROLLER_ARGV_ALLOCATION_FAILED\n", stderr);
        return 15;
    }
    application_arguments[0] = (char *)executable;
    for (int index = 0; index < extra_arguments; ++index)
        application_arguments[index + 1] = argv[index + 5];
    pid_t child = fork();
    if (child == 0) {
        execv(executable, application_arguments);
        dprintf(STDERR_FILENO, "APP_EXEC_FAILED|path=%s|errno=%d\n",
                executable, errno);
        _exit(127);
    }
    free(application_arguments);
    if (child < 0) {
        fprintf(stderr, "APP_SPAWN_FAILED|path=%s|errno=%d\n",
                executable, errno);
        XCloseDisplay(display);
        return 14;
    }
    app_pid = child;
#ifdef SYS_pidfd_open
    app_pidfd = (int)syscall(SYS_pidfd_open, child, 0);
    if (app_pidfd < 0) {
        fprintf(stderr, "APP_PIDFD_OPEN_FAILED|pid=%ld|errno=%d\n",
                (long)child, errno);
        fail_step("open-application-pidfd");
    }
#else
    fputs("APP_PIDFD_OPEN_UNAVAILABLE\n", stderr);
    fail_step("open-application-pidfd");
#endif

    long long deadline = now_ms() + DEADLINE_MS;
    Window window = None;
    while (window == None) {
        window = find_title(display, root, title);
        if (window != None) break;
        if (!wait_application_or_x_event(display, "find-application-window",
                                         deadline)) {
            XEvent event;
            XNextEvent(display, &event);
            if (event.type == CreateNotify) {
                XSelectInput(display, event.xcreatewindow.window,
                             PropertyChangeMask | StructureNotifyMask);
                XSync(display, False);
            }
        }
        int status = 0;
        pid_t waited = waitpid(child, &status, WNOHANG);
        if (waited == child) {
            app_pid = -1;
            close(app_pidfd);
            app_pidfd = -1;
            int exit_status = WIFEXITED(status) ? WEXITSTATUS(status) :
                              WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1;
            printf("APP_EXIT_BEFORE_WINDOW|status=%d\n", exit_status);
            printf("APP_REAPED|pid=%ld|killed=0|waited=1|status=%d\n",
                   (long)child, exit_status);
            XCloseDisplay(display);
            return 3;
        }
        if (waited < 0 && errno != EINTR) fail_step("wait-for-window");
    }
    printf("EXTERNAL_WINDOW_FOUND|title=%s|window=%lu\n", title, window);
    printf("SDL_WINDOW_FOUND|title=%s|window=%lu\n", title, window);
    XSelectInput(display, window,
                 PropertyChangeMask | ExposureMask | StructureNotifyMask);
    XSync(display, False);

    if (strcmp(event, "escape") == 0) {
        send_escape(display);
    } else if (strcmp(event, "quit") == 0) {
        send_window_close(display, window);
#ifdef JAI_SNAKE_PLAYFIELD
    } else if (strcmp(event, "snake-play") == 0) {
        snake_play(display, window);
#endif
    } else if (strcmp(event, "drag") == 0 ||
               strcmp(event, "wrong-window-drag") == 0) {
        Atom state_atom = XInternAtom(display, "_ORACLE_DRAG_STATE", False);
        ControlState initial = wait_for_control_state(
            display, window, state_atom, -1, 0,
            "initial-application-state", now_ms() + DEADLINE_MS);
        unsigned long initial_knob = pixel(display, window, 28, 60);
        unsigned long initial_target = pixel(display, window, 192, 60);
        if (initial_knob != 0xcc3300UL || initial_target != 0x606060UL)
            fail_step("initial-application-pixels");

        Window drag_target = window;
        Window expected_child = window;
        if (strcmp(event, "wrong-window-drag") == 0) {
            drag_target = find_title(display, root, "oracle-drag-decoy");
            if (drag_target == None) fail_step("find-decoy-window");
            expected_child = drag_target;
        }
        int steps = 0;
        drag_window(display, drag_target, expected_child, &steps);
        printf("XTEST_DRAG|button=1|motions=%d|target=%s\n",
               steps, strcmp(event, "drag") == 0 ? "application" : "decoy");

        if (strcmp(event, "drag") == 0) {
            ControlState changed = wait_for_control_state(
                display, window, state_atom, initial.frame, 1,
                "application-drag-state", now_ms() + DEADLINE_MS);
            if (changed.moves != DRAG_STEPS || changed.value != 100)
                fail_step("application-drag-result");
            unsigned long final_start = pixel(display, window, 28, 60);
            unsigned long final_target = pixel(display, window, 192, 60);
            if (final_start != 0x606060UL || final_target != 0x0033ccUL)
                fail_step("application-drag-pixels");
            printf("DRAG_PIXEL_CHANGED|before=%lu,%lu|after=%lu,%lu\n",
                   initial_knob, initial_target, final_start, final_target);
            printf("DRAG_STATE_CHANGED|motions=%d|released=%d|value=%d\n",
                   changed.moves, changed.releases, changed.value);
        } else {
            ControlState unchanged;
            if (!control_state(display, window, state_atom, &unchanged) ||
                unchanged.value != initial.value ||
                unchanged.moves != initial.moves ||
                unchanged.releases != initial.releases)
                fail_step("wrong-window-drag-changed-state");
            unsigned long final_start = pixel(display, window, 28, 60);
            unsigned long final_target = pixel(display, window, 192, 60);
            if (final_start != initial_knob || final_target != initial_target)
                fail_step("wrong-window-drag-changed-pixels");
            puts("WRONG_WINDOW_NO_EFFECT|state=0|pixels=unchanged");
        }
        send_window_close(display, window);
    } else {
        fail_step("unknown-application-event");
    }

    int status = wait_for_application_exit(display, "application-exit",
                                           now_ms() + DEADLINE_MS);
    if (status != 0) return 4;
    if (strcmp(event, "escape") == 0 || strcmp(event, "quit") == 0)
        printf("SDL_APP_EXIT|status=%d\n", status);
    if (find_title(display, root, title) != None)
        fail_step("application-window-not-destroyed");
    puts("EXTERNAL_WINDOW_DESTROYED|1");
    if (strcmp(event, "escape") == 0 || strcmp(event, "quit") == 0)
        puts("SDL_WINDOW_DESTROYED|1");
    XCloseDisplay(display);
    return 0;
}

int main(int argc, char **argv) {
    if (argc == 3 && strcmp(argv[1], "--fixture") == 0) return fixture(argv[2]);
    if (argc >= 5 && strcmp(argv[1], "--application") == 0)
        return run_application(argv[2], argv[3], argv[4], argc, argv);
    if (argc != 3) return 64;
    return run(argv[1], argv[2]);
}

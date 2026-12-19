#define _POSIX_C_SOURCE 200809L
#include <X11/Xatom.h>
#include <X11/Xlib.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    APP_WIDTH = 220,
    APP_HEIGHT = 120,
    DECOY_X = 300,
    TRACK_X = 20,
    TRACK_Y = 50,
    TRACK_WIDTH = 180,
    KNOB_WIDTH = 16,
    KNOB_HEIGHT = 24,
};

static int slider_value;
static int drag_moves;
static int drag_releases;
static int dragging;
static int frame;

static void draw_window(Display *display, Window window, int value) {
    GC gc = DefaultGC(display, 0);
    XSetForeground(display, gc, 0x202020);
    XFillRectangle(display, window, gc, 0, 0, APP_WIDTH, APP_HEIGHT);
    XSetForeground(display, gc, 0x606060);
    XFillRectangle(display, window, gc, TRACK_X, TRACK_Y, TRACK_WIDTH, KNOB_HEIGHT);
    XSetForeground(display, gc, value == 0 ? 0xcc3300 : 0x0033cc);
    int knob_x = TRACK_X + (TRACK_WIDTH - KNOB_WIDTH) * value / 100;
    XFillRectangle(display, window, gc, knob_x, TRACK_Y, KNOB_WIDTH, KNOB_HEIGHT);
}

static void publish_state(Display *display, Window window, Atom state_atom) {
    draw_window(display, window, slider_value);
    char state[128];
    snprintf(state, sizeof(state), "frame=%d;value=%d;moves=%d;released=%d",
             ++frame, slider_value, drag_moves, drag_releases);
    XChangeProperty(display, window, state_atom, XA_STRING, 8, PropModeReplace,
                    (const unsigned char *)state, (int)strlen(state));
    XFlush(display);
}

static int slider_value_from_x(int x) {
    int first_center = TRACK_X + KNOB_WIDTH / 2;
    int last_center = TRACK_X + TRACK_WIDTH - KNOB_WIDTH / 2;
    if (x < first_center) x = first_center;
    if (x > last_center) x = last_center;
    return (x - first_center) * 100 / (last_center - first_center);
}

int main(void) {
    setvbuf(stdout, NULL, _IONBF, 0);
    Display *display = XOpenDisplay(NULL);
    if (!display) {
        fputs("CONTROL_APP_NO_DISPLAY\n", stderr);
        return 10;
    }
    Window root = DefaultRootWindow(display);
    Window main_window = XCreateSimpleWindow(
        display, root, 20, 40, APP_WIDTH, APP_HEIGHT, 0, 0, 0x202020);
    Window decoy_window = XCreateSimpleWindow(
        display, root, DECOY_X, 40, APP_WIDTH, APP_HEIGHT, 0, 0, 0x202020);
    if (!main_window || !decoy_window) {
        fputs("CONTROL_APP_CREATE_WINDOW_FAILED\n", stderr);
        XCloseDisplay(display);
        return 11;
    }

    XStoreName(display, main_window, "oracle-drag-app");
    XStoreName(display, decoy_window, "oracle-drag-decoy");
    Atom delete_protocol = XInternAtom(display, "WM_DELETE_WINDOW", False);
    XSetWMProtocols(display, main_window, &delete_protocol, 1);
    Atom state_atom = XInternAtom(display, "_ORACLE_DRAG_STATE", False);
    long main_events = ExposureMask | ButtonPressMask | ButtonReleaseMask |
                       PointerMotionMask | StructureNotifyMask;
    XSelectInput(display, main_window, main_events);
    XSelectInput(display, decoy_window, ExposureMask | StructureNotifyMask);
    XMapWindow(display, main_window);
    XMapWindow(display, decoy_window);
    XFlush(display);
    puts("CONTROL_APP_STARTED|windows=2");
    fputs("CONTROL_APP_STDERR|started\n", stderr);

    for (;;) {
        XEvent event;
        XNextEvent(display, &event);
        if (event.xany.window == main_window && event.type == Expose) {
            publish_state(display, main_window, state_atom);
        } else if (event.xany.window == decoy_window && event.type == Expose) {
            draw_window(display, decoy_window, 0);
            XFlush(display);
        } else if (event.xany.window == main_window &&
                   event.type == ButtonPress &&
                   event.xbutton.button == Button1) {
            dragging = 1;
            drag_moves = 0;
            slider_value = slider_value_from_x(event.xbutton.x);
            publish_state(display, main_window, state_atom);
        } else if (event.xany.window == main_window &&
                   event.type == MotionNotify && dragging &&
                   (event.xmotion.state & Button1Mask)) {
            ++drag_moves;
            slider_value = slider_value_from_x(event.xmotion.x);
            publish_state(display, main_window, state_atom);
        } else if (event.xany.window == main_window &&
                   event.type == ButtonRelease &&
                   event.xbutton.button == Button1 && dragging) {
            dragging = 0;
            ++drag_releases;
            slider_value = slider_value_from_x(event.xbutton.x);
            publish_state(display, main_window, state_atom);
            printf("CONTROL_APP_DRAG|motions=%d|released=%d|value=%d\n",
                   drag_moves, drag_releases, slider_value);
        } else if (event.xany.window == main_window &&
                   event.type == ClientMessage &&
                   (Atom)event.xclient.data.l[0] == delete_protocol) {
            XDestroyWindow(display, decoy_window);
            XDestroyWindow(display, main_window);
            XSync(display, False);
            printf("CONTROL_APP_EXIT|value=%d|releases=%d\n",
                   slider_value, drag_releases);
            XCloseDisplay(display);
            return 0;
        }
    }
}

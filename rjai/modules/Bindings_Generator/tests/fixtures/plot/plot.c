#include "plot.h"

_Static_assert(sizeof(Mark) == 16, "mark size");
_Static_assert(__builtin_offsetof(Mark, shade) == 12, "ink offset");

static int previous;
_Bool plot_enabled(int style) {
    previous = style;
    return style == DOT;
}
int plot_previous(void) { return previous; }
int plot_score(const Mark *mark, Measure measure) {
    return mark->samples + measure(mark);
}
Offset plot_shift(Offset origin, Offset delta) {
    return (Offset){origin.x + delta.x, origin.y + delta.y};
}

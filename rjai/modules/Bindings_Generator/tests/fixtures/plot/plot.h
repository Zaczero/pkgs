#pragma once

typedef struct Ink { unsigned char r, g, b, coverage; } Ink;
#define INK_PEAR ((Ink){178, 191, 43, 210})
#define INK_PLUM ((Ink){108, 48, 96, 238})

typedef struct Offset { float x, y; } Offset;
typedef enum Stroke { DOT = 7, DASH = 313 } Stroke;
typedef enum PlotFlags { SNAP = 1, FADE = 4 } PlotFlags;
typedef struct Mark {
    Offset origin;
    union { float radius; int samples; };
    Ink shade;
} Mark;

typedef int (*Measure)(const Mark *mark);
int plot_score(const Mark *mark, Measure measure);
_Bool plot_enabled(int style);
int plot_previous(void);
Offset plot_shift(Offset origin, Offset delta);
static inline int local_only(void) { return 0; }
int not_in_archive(void);

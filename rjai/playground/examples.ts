/** Runnable source examples returned verbatim by the API. */
export const examples = [
  {
    id: "hello",
    title: "Hello, Sailor!",
    source: String.raw`#import "Basic";

main :: () {
    who := "Sailor";
    print("Hello, %!\n", who);
}
`,
  },
  {
    id: "donut",
    title: "Spinning Donut",
    source: String.raw`#import "Basic";
#import "Math";

#if OS == .WASM {
    sleep_milliseconds :: (ms: int) #foreign;
}

circle :: (angle: float) -> float, float {
    return cos(angle), sin(angle);
}

main :: () {
    // Try reversing the shades.
    INK :: ".:;-=+*#%@";

    // Only the tilt and spin change each frame.
    ring: [128] struct { x, y: float; };
    tube: [48]  struct { rim, z: float; };

    for *p, i: ring {
        angle := i * (2 * PI / ring.count);
        p.x, p.y = circle(angle);
    }
    for *p, i: tube {
        angle := i * (2 * PI / tube.count);
        p.rim, p.z = circle(angle);
    }

    // 40 columns plus a newline per row.
    screen: [18][41] u8;

    for frame: 0..180 {
        depth: [18][40] float;
        memset(*screen, #char " ", size_of(screen));

        // Tilt the ring, then spin it.
        t    := 0.035 * frame;
        c, s := circle(0.65 + 1.1 * sin(2 * t));
        a, b := circle(t);

        for center: ring {
            using center;
            up := x*b + y*c*a;

            for point: tube {
                using point;
                r := 2 + rim;
                h := r*y*c - z*s;

                u := r*x*a - h*b;
                v := r*x*b + h*a;
                col := cast(int) (20 + 5.90*u);
                row := cast(int) ( 9 + 2.95*v);

                // Keep the closest point.
                d := 4 + r*y*s + z*c;
                if d <= depth[row][col] continue;
                depth[row][col] = d;

                // Light from above.
                light := rim*(y*s - up) + z*(c + s*a);
                shade := cast(int) (4 + 4*light);
                index := clamp(shade, 0, INK.count - 1);
                screen[row][col] = INK[index];
            }
        }

        for y: 0..screen.count-1 {
            screen[y][40] = #char "\n";
        }

        write_string("\x1b[2J\x1b[H\x1b[36m");
        write_string(.{size_of(screen), screen[0].data});
        write_string("\x1b[0m");
        sleep_milliseconds(40);
    }
}
`,
  },
  {
    id: "cats",
    title: "Disco Cats",
    source: String.raw`#import "Basic";
#import "String";

#if OS == .WASM {
    sleep_milliseconds :: (ms: int) #foreign;
    play_note :: (pitch: int, ms: int)
        #foreign;
}

// Four poses, each nine characters wide.
DANCE :: #string END
|  /\_/\  |  /\_/\  |  /\_/\  |  /\_/\  |
| ( o.o ) | ( ^.^ ) | ( o.o ) | ( ^.^ ) |
| \(___)- | -(___)- | -(___)/ | \(___)/ |
|  /  |   |   | |   |   |  \  |  /   \  |
END

main :: () {
    LAG   :: 1; // Try 0 to dance in sync.
    WIDTH :: 9;

    poses := line_split(DANCE, skip_empty = true);
    defer array_free(poses);

    LIGHTS :: string.[
        "\x1b[34m", "\x1b[35m",
        "\x1b[31m", "\x1b[36m",
    ];

    // A minor, F, G, E minor.
    BASS   :: int.[45, 41, 43, 40];
    THIRDS :: int.[ 3,  4,  4,  3];
    RIFF   :: int.[0, 7, 12, 7, 0, 12, 12, 7];

    b: String_Builder;
    for t: 0..95 {
        append(*b, "\x1b[2J\x1b[H\n");
        for row: 0..2 {
            for line: poses {
                append(*b, "  ");
                for col: 0..3 {
                    lag   := (row + col) * LAG;
                    step  := (t + lag) % LIGHTS.count;
                    start := 1 + step * (WIDTH + 1);
                    pose  := slice(line, start, WIDTH);

                    append(*b, LIGHTS[step]);
                    append(*b, pose);
                }
                append(*b, "\n");
            }
            append(*b, "\n");
        }
        append(*b, "\x1b[0m");
        write_builder(*b);

        #if OS == .WASM {
            bar  := (t / 16) % BASS.count;
            root := BASS[bar];

            if t % 2 == 0 {
                beat := (t / 2) % RIFF.count;
                play_note(root + RIFF[beat], 180);
            }
            if t % 4 == 2 {
                play_note(root + 19, 95);
                play_note(root + 24 + THIRDS[bar], 95);
            }
        }

        sleep_milliseconds(125);
    }
}
`,
  },
  {
    id: "lava",
    title: "Lava Fountain",
    source: String.raw`#import "Basic";
#import "Math";

#if OS == .WASM {
    sleep_milliseconds :: (ms: int) #foreign;
}

main :: () {
    // Try 0.08 for a gentler fountain.
    GRAVITY :: 0.045;

    particles: [120] struct { vx, vy: float; };
    for *p, i: particles {
        p.vx = 0.85 * sin(cast(float) (i * 37));
        p.vy = 1.0 + 0.25 * cos(cast(float) i);
    }

    b: String_Builder;
    for t: 0..159 {
        sky: [17][39] u8;
        for particle, i: particles {
            age  := (t + i) % 32;
            rise := particle.vy - GRAVITY * age;
            x := cast(int) (19.5 + age * particle.vx);
            y := cast(int) (10   - age * rise);

            if x < 0 || x >= 39 continue;
            if y < 0 || y >= 17 continue;
            sky[y][x] = "@**+:."[age / 6];
        }
        sky[t / 10][35] = #char "*"; // A falling star.

        append(*b, "\x1b[2J\x1b[H");
        for row, y: sky {
            stream := 20 - (y + t/3) % 3;
            radius := 3 + (y - 10) * 2;

            for c, x: row {
                if y >= 10 && abs(x - 19) <= radius {
                    if abs(x - stream) <= 1 {
                        append(*b, "\x1b[31m@");
                    } else {
                        append(*b, "\x1b[37m#");
                    }
                } else if c {
                    append(*b, "\x1b[33m");
                    append(*b, c);
                } else {
                    append(*b, " ");
                }
            }
            append(*b, "\n");
        }
        append(*b, "\x1b[0m");
        write_builder(*b);
        sleep_milliseconds(60);
    }
}
`,
  },
  {
    id: "sokoban",
    title: "Sokoban",
    source: String.raw`#import "Basic";
#import "Hash_Table";

#if OS == .WASM {
    sleep_milliseconds :: (ms: int) #foreign;
}

// Try moving @ two squares up.
LEVEL :: string.[
    "  #####  ",
    "###   ###",
    "# $ # $ #",
    "# .$@$. #",
    "# . # . #",
    "###   ###",
    "  #####  ",
];

// One bit per square, including the walls.
WIDTH :: LEVEL[0].count;
bit :: (i: int) -> u64 { return 1 << i; }

State :: struct {
    player: int;
    crates: u64;
    parent := -1;
}

main :: () {
    start: State;
    walls, goals: u64;
    for row, y: LEVEL {
        for c, x: row {
            i := y * WIDTH + x;
            if c == {
                case #char "@"; start.player = i;
                case #char "$"; start.crates |= bit(i);
                case #char "#"; walls        |= bit(i);
                case #char "."; goals        |= bit(i);
            }
        }
    }

    // Crates cannot leave a corner.
    sides := (walls << 1) | (walls >> 1);
    ends  := (walls << WIDTH) | (walls >> WIDTH);

    corners := sides & ends;
    blocked := walls | (corners & ~goals);

    // Breadth first gives a shortest solution.
    // Map each crate layout to visited squares.
    queue: [..]State;
    seen: Table(u64, u64);
    defer array_free(queue);
    defer deinit(*seen);

    table_add(*seen, start.crates, bit(start.player));
    array_add(*queue, start);

    head := 0;
    while head < queue.count {
        s := queue[head];
        if s.crates == goals {
            replay(queue, head);
            return;
        }

        for d: int.[-1, 1, -WIDTH, WIDTH] {
            p := s.player + d;
            if walls & bit(p) continue;

            crates := s.crates;
            if crates & bit(p) {
                next := bit(p + d);
                if (blocked | crates) & next continue;
                crates ^= bit(p) | next;
            }

            visited, _ := find_or_add(*seen, crates);
            if visited.* & bit(p) continue;
            visited.* |= bit(p);
            array_add(*queue, State.{p, crates, head});
        }
        head += 1;
    }
    print("No solution.\n");
}

replay :: (queue: []State, index: int) -> int {
    s := queue[index];
    step := 0;
    if s.parent >= 0 {
        step = replay(queue, s.parent) + 1;
    }
    draw(s, step);
    return step;
}

draw :: (s: State, step: int) {
    left := 0;
    b: String_Builder;
    append(*b, "\x1b[2J\x1b[H");
    for row, y: LEVEL {
        append(*b, "\n   ");
        for c, x: row {
            i := y * WIDTH + x;
            goal := c == #char ".";

            if i == s.player {
                append(*b, "\x1b[34m@ ");
            } else if s.crates & bit(i) {
                if goal {
                    append(*b, "\x1b[32m* ");
                } else {
                    append(*b, "\x1b[33m$ ");
                    left += 1;
                }
            } else if goal {
                append(*b, "\x1b[31m. ");
            } else if c == #char "#" {
                append(*b, "\x1b[37m# ");
            } else {
                append(*b, "  ");
            }
        }
    }
    append(*b, "\x1b[0m\n\n   ");
    if left {
        print(*b, "Move %, % to go\n", step, left);
    } else {
        print(*b, "Solved in % moves.\n", step);
    }
    write_builder(*b);
    sleep_milliseconds(150);
}
`,
  },
  {
    id: "stack",
    title: "A Tiny Language",
    source: String.raw`#import "Basic";

// Compile a postfix formula to Jai. Try "xx*xx**".
EXPR :: #run formula("xx*x+");
f :: (x: int) -> int { return #insert EXPR; }

formula :: (text: string) -> string {
    stack: [..]string;
    defer array_free(stack);

    for text {
        if it == #char "x" {
            array_add(*stack, "x");
            continue;
        }

        assert(it == #char "+" || it == #char "*");
        assert(stack.count >= 2);

        right := pop(*stack);
        left  := pop(*stack);
        op    := ifx it == #char "+" then "+" else "*";
        expr  := tprint("(%%%)", left, op, right);
        array_add(*stack, expr);
    }

    assert(stack.count == 1);
    return stack[0];
}

main :: () {
    print("f(x) = %\n", EXPR);
    for x: 1..5 print("f(%) = %\n", x, f(x));
}
`,
  },
] as const;

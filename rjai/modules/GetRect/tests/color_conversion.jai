probe :: () -> s32 {
    h, s, v := rgb_to_hsv(.2, .4, .8);
    if abs(h - 220) > .001 || abs(s - .75) > .0001 || v != .8 return 1;
    hsv := rgb_to_hsv(Vector3.{.2, .4, .8});
    if hsv.x != h || hsv.y != s || hsv.z != v return 2;
    r, g, b := hsv_to_rgb(h, s, v);
    if abs(r - .2) > .0001 || abs(g - .4) > .0001 || abs(b - .8) > .0001 return 3;
    rgb := hsv_to_rgb(hsv);
    if rgb.x != r || rgb.y != g || rgb.z != b return 4;

    gray := rgb_to_hsv(Vector3.{.35, .35, .35});
    if gray.x != 0 || gray.y != 0 || gray.z != .35 return 5;
    black := rgb_to_hsv(Vector3.{});
    if black.x != 0 || black.y != 0 || black.z != 0 return 6;
    red := hsv_to_rgb(Vector3.{360, 1, 1});
    if red.x != 1 || red.y != 0 || red.z != 0 return 7;
    blue := hsv_to_rgb(Vector3.{-120.0, 1, 1});
    if blue.x != 0 || blue.y != 0 || blue.z != 1 return 8;
    cycled := hsv_to_rgb(Vector3.{840, .5, .8});
    if abs(cycled.x - .4) > .0001 || cycled.y != .8 || abs(cycled.z - .4) > .0001 return 9;
    return 0;
}

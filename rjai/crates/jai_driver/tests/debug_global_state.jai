Snake :: struct { x: s32; y: s32; }
Food :: struct { x: s32; }
Mode :: enum s32 { OFF :: 0; ON :: 5; }

#scope_file
snake: [256] Snake;
pause: bool;

#scope_module
fruit: Food = .{11};
framesCounter: s32 = 3;
mode: Mode = .ON;

UpdateGame :: () -> s32 #no_context {
    snake[0].x = 21;
    snake[0].y = -9;
    fruit.x += 8;
    framesCounter += 16;
    pause = true;
    return snake[0].x + fruit.x + framesCounter + cast(s32) mode;
}

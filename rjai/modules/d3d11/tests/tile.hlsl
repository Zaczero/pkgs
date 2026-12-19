RWTexture2D<uint> tile : register(u0);

[numthreads(4, 2, 1)]
void stamp(uint3 pixel : SV_DispatchThreadID) {
    tile[pixel.xy] = 0x13570001u + (pixel.y << 8) + pixel.x;
}

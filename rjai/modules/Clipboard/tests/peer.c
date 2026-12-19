// Independent native reader/writer for native.jai. Never run on a shared desktop.
#include <string.h>
#ifdef _WIN32
// cl /W4 peer.c user32.lib
#include <windows.h>

int main(int argc, char **argv) {
    int image = argc == 2 && !strcmp(argv[1], "image");
    if (!image && argc != 1) return 1;
    HWND window = CreateWindowW(L"STATIC", NULL, 0, 0, 0, 0, 0,
                                HWND_MESSAGE, NULL, GetModuleHandleW(NULL), NULL);
    if (!window) return 2;
    int status = 3;
    if (OpenClipboard(window)) {
        HANDLE data = GetClipboardData(image ? CF_DIB : CF_UNICODETEXT);
        const void *bytes = data ? GlobalLock(data) : NULL;
        if (bytes) {
            static const WCHAR expected[] = L"caf\u00e9 \U0001f34e\r\n";
            const BITMAPINFOHEADER *dib = bytes;
            static const BYTE row[] = {0, 0, 255, 255, 128, 0, 0, 0};
            if (image) {
                if (GlobalSize(data) >= sizeof(*dib) + sizeof(row) &&
                    dib->biSize == sizeof(*dib) && dib->biWidth == 2 && dib->biHeight == 1 &&
                    dib->biBitCount == 24 && !memcmp(dib + 1, row, sizeof(row))) status = 0;
            } else if (GlobalSize(data) >= sizeof(expected) && !memcmp(bytes, expected, sizeof(expected))) {
                status = 0;
            }
            GlobalUnlock(data);
        }
        if (!status && !EmptyClipboard()) status = 4;
        if (!status && !image) {
            static const WCHAR reply[] = L"peer \u65e5\u672c\u8a9e \U0001f350";
            HANDLE out = GlobalAlloc(GMEM_MOVEABLE | GMEM_ZEROINIT, sizeof(reply));
            void *dest = out ? GlobalLock(out) : NULL;
            if (dest) {
                memcpy(dest, reply, sizeof(reply));
                GlobalUnlock(out);
            }
            if (!dest || !SetClipboardData(CF_UNICODETEXT, out)) {
                if (out) GlobalFree(out);
                status = 5;
            }
        }
        if (!CloseClipboard()) status = 6;
    }
    DestroyWindow(window);
    return status;
}
#else
// clang -fobjc-arc -x objective-c -framework AppKit peer.c -o peer
#import <AppKit/AppKit.h>

int main(int argc, char **argv) {
    @autoreleasepool {
        NSPasteboard *board = [NSPasteboard generalPasteboard];
        if (argc == 2 && !strcmp(argv[1], "image")) {
            NSImage *image = [[NSImage alloc] initWithPasteboard:board];
            NSData *tiff = [image TIFFRepresentation];
            if (!tiff) return 1;
            NSBitmapImageRep *rep = [NSBitmapImageRep imageRepWithData:tiff];
            if (rep.pixelsWide != 2 || rep.pixelsHigh != 1) return 1;
            NSColor *red = [[rep colorAtX:0 y:0] colorUsingColorSpace:[NSColorSpace sRGBColorSpace]];
            NSColor *blue = [[rep colorAtX:1 y:0] colorUsingColorSpace:[NSColorSpace sRGBColorSpace]];
            if (red.redComponent < 0.9 || blue.blueComponent < 0.9) return 2;
            [board clearContents];
            return 0;
        }
        if (argc != 1 || ![[board stringForType:NSPasteboardTypeString] isEqualToString:@"café 🍎\r\n"]) return 3;
        [board clearContents];
        return [board writeObjects:@[@"peer 日本語 🍐"]] ? 0 : 4;
    }
}
#endif

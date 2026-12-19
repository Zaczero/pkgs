// Win32 x64 and ARM64 SDK bindings. Wide names are NUL-terminated unless a count is
// supplied; use Windows_Utf8 to convert counted Jai strings.
#scope_file;
kernel32 :: #system_library "kernel32";
user32   :: #system_library "user32";
winmm    :: #system_library "winmm";
shell32  :: #system_library "shell32";
comdlg32 :: #system_library "comdlg32";
gdi32    :: #system_library "gdi32";
opengl32 :: #system_library "opengl32";
xinput   :: #system_library "xinput";

#scope_export;
#load "com.jai";

DWORD :: u32;
WORD :: u16;
size_t :: u64;
BOOL :: enum s32 { FALSE :: 0; TRUE :: 1; }

HANDLE :: #type,distinct *u8;
HINSTANCE :: HANDLE;
HMODULE :: HINSTANCE;
HWND :: HANDLE;
HMENU :: HANDLE;
HBRUSH :: HANDLE;
HICON :: HANDLE;
HCURSOR :: HANDLE;
WPARAM :: u64;
LPARAM :: s64;
LRESULT :: s64;

FILETIME :: struct { dwLowDateTime: u32; dwHighDateTime: u32; }
LARGE_INTEGER :: union { struct { LowPart: u32; HighPart: s32; } QuadPart: s64; }

RECT :: struct { left, top, right, bottom: s32; }
POINT :: struct { x, y: s32; }

WNDPROC :: #type (hWnd: HWND, message: u32, wParam: WPARAM, lParam: LPARAM) -> LRESULT #c_call;
WNDCLASSEXW :: struct {
    cbSize: u32;
    style: u32;
    lpfnWndProc: WNDPROC;
    cbClsExtra: s32;
    cbWndExtra: s32;
    hInstance: HINSTANCE;
    hIcon: HICON;
    hCursor: HCURSOR;
    hbrBackground: HBRUSH;
    lpszMenuName: *u16;
    lpszClassName: *u16;
    hIconSm: HICON;
}

MSG :: struct {
    hwnd: HWND;
    message: u32;
    wParam: WPARAM;
    lParam: LPARAM;
    time: DWORD;
    pt: POINT;
    lPrivate: DWORD;
}

LPOFNHOOKPROC :: #type (window: HWND, message: u32, wParam: WPARAM, lParam: LPARAM) -> u64 #c_call;
OPENFILENAMEW :: struct {
    lStructSize: u32;
    hwndOwner: HWND;
    hInstance: HINSTANCE;
    lpstrFilter: *u16;
    lpstrCustomFilter: *u16;
    nMaxCustFilter: u32;
    nFilterIndex: u32;
    lpstrFile: *u16;
    nMaxFile: u32;
    lpstrFileTitle: *u16;
    nMaxFileTitle: u32;
    lpstrInitialDir: *u16;
    lpstrTitle: *u16;
    Flags: u32;
    nFileOffset: u16;
    nFileExtension: u16;
    lpstrDefExt: *u16;
    lCustData: LPARAM;
    lpfnHook: LPOFNHOOKPROC;
    lpTemplateName: *u16;
    pvReserved: *void;
    dwReserved: u32;
    FlagsEx: u32;
}

STD_INPUT_HANDLE : DWORD : 0xfffffff6;
STD_OUTPUT_HANDLE : DWORD : 0xfffffff5;
STD_ERROR_HANDLE : DWORD : 0xfffffff4;
FILE_END :: 2;
OFN_NOCHANGEDIR :: 0x00000008;
PM_REMOVE : u32 : 0x0001;
CW_USEDEFAULT : s32 : -2147483648;
SW_SHOW :: 5;
MB_OK :: 0;
MB_ICONERROR :: 0x00000010;
WS_OVERLAPPED :: 0;
WS_CAPTION :: 0x00c00000;
WS_SYSMENU :: 0x00080000;
WS_THICKFRAME :: 0x00040000;
WS_MINIMIZEBOX :: 0x00020000;
WS_MAXIMIZEBOX :: 0x00010000;
WS_OVERLAPPEDWINDOW : u32 : 0x00cf0000;
CS_VREDRAW :: 0x0001;
CS_HREDRAW :: 0x0002;
CS_OWNDC :: 0x0020;
GWL_USERDATA :: -21;

WM_SIZE :: 0x0005;
WM_CLOSE :: 0x0010;
WM_KEYDOWN :: 0x0100;
WM_KEYUP :: 0x0101;
WM_SYSKEYDOWN :: 0x0104;
WM_SYSKEYUP :: 0x0105;
WM_MOUSEMOVE :: 0x0200;
WM_LBUTTONDOWN :: 0x0201;
WM_LBUTTONUP :: 0x0202;
WM_MBUTTONDOWN :: 0x0207;
WM_MBUTTONUP :: 0x0208;
WM_RBUTTONDOWN :: 0x0204;
WM_RBUTTONUP :: 0x0205;
WM_MOUSEWHEEL :: 0x020a;
WM_MOUSEHWHEEL :: 0x020e;
WM_CHAR :: 0x0102;

VK_BACK :: 0x08; VK_TAB :: 0x09; VK_RETURN :: 0x0d; VK_ESCAPE :: 0x1b;
VK_SPACE :: 0x20; VK_PRIOR :: 0x21; VK_NEXT :: 0x22; VK_END :: 0x23; VK_HOME :: 0x24;
VK_LEFT :: 0x25; VK_UP :: 0x26; VK_RIGHT :: 0x27; VK_DOWN :: 0x28;
VK_LSHIFT :: 0xa0; VK_RSHIFT :: 0xa1; VK_LCONTROL :: 0xa2; VK_RCONTROL :: 0xa3;
VK_LMENU :: 0xa4; VK_RMENU :: 0xa5; VK_DELETE :: 0x2e;
VK_F1 :: 0x70; VK_F2 :: 0x71; VK_F3 :: 0x72; VK_F4 :: 0x73; VK_F5 :: 0x74; VK_F6 :: 0x75;
VK_F7 :: 0x76; VK_F8 :: 0x77; VK_F9 :: 0x78; VK_F10 :: 0x79; VK_F11 :: 0x7a; VK_F12 :: 0x7b;
IDC_ARROW :: cast(*u16) 32512;
IDC_HAND :: cast(*u16) 32649;
IDC_IBEAM :: cast(*u16) 32513;

SetProcessDPIAware :: () -> s32 #foreign user32;
timeBeginPeriod :: (period: u32) -> u32 #foreign winmm;
timeEndPeriod :: (period: u32) -> u32 #foreign winmm;
DragAcceptFiles :: (hWnd: HWND, accept: BOOL) #foreign shell32;
GetStdHandle :: (standard_handle: DWORD) -> HANDLE #foreign kernel32;
GetConsoleMode :: (handle: HANDLE, mode: *DWORD) -> BOOL #foreign kernel32;
SetConsoleMode :: (handle: HANDLE, mode: DWORD) -> BOOL #foreign kernel32;
ReadFile :: (file: HANDLE, buffer: *void, to_read: DWORD, did_read: *DWORD, overlapped: *OVERLAPPED = null) -> BOOL #foreign kernel32;
SetFilePointer :: (file: HANDLE, distance: s32, new_position: *s32, move_method: u32) -> u32 #foreign kernel32;
GetCurrentProcessId :: () -> u32 #foreign kernel32;
GetLastError :: () -> u32 #foreign kernel32;
GetSystemTimePreciseAsFileTime :: (result: *FILETIME) #foreign kernel32;
GetModuleHandleW :: (module_name: *u16) -> HINSTANCE #foreign kernel32;
MessageBoxW :: (hWnd: HWND, text: *u16, caption: *u16, kind: u32) -> s32 #foreign user32;
MessageBoxA :: (hWnd: HWND, text: *u8, caption: *u8, kind: u32) -> s32 #foreign user32;
AdjustWindowRect :: (rect: *RECT, style: u32, menu: BOOL) -> BOOL #foreign user32;
CreateWindowExW :: (ex_style: DWORD, class_name: *u16, window_name: *u16, style: u32, x, y, width, height: s32, parent: HWND, menu: HMENU, instance: HINSTANCE, parameter: *void) -> HWND #foreign user32;
RegisterClassExW :: (window_class: *WNDCLASSEXW) -> u16 #foreign user32;
SetWindowLongPtrW :: (window: HWND, index: s32, value: s64) -> s64 #foreign user32;
ShowWindow :: (window: HWND, command: s32) -> s32 #foreign user32;
UpdateWindow :: (window: HWND) -> s32 #foreign user32;
LoadCursorW :: (instance: HINSTANCE, cursor: *u16) -> HCURSOR #foreign user32;
SetCursor :: (cursor: HCURSOR) -> HCURSOR #foreign user32;
ShowCursor :: (show: s32) -> s32 #foreign user32;
ClientToScreen :: (window: HWND, point: *POINT) -> s32 #foreign user32;
PeekMessageW :: (message: *MSG, window: HWND, minimum: u32, maximum: u32, remove: u32) -> s32 #foreign user32;
TranslateMessage :: (message: *MSG) -> s32 #foreign user32;
DispatchMessageW :: (message: *MSG) -> LRESULT #foreign user32;
DefWindowProcW :: (window: HWND, message: u32, wParam: WPARAM, lParam: LPARAM) -> LRESULT #foreign user32;
GetOpenFileNameW :: (file_name: *OPENFILENAMEW) -> BOOL #foreign comdlg32;

ERROR_SUCCESS :: 0;
ERROR_FILE_NOT_FOUND :: 2;
ERROR_PATH_NOT_FOUND :: 3;
ERROR_ACCESS_DENIED :: 5;
ERROR_INVALID_HANDLE :: 6;
ERROR_NOT_ENOUGH_MEMORY :: 8;
ERROR_NO_MORE_FILES :: 18;
ERROR_SHARING_VIOLATION :: 32;
ERROR_HANDLE_EOF :: 38;
ERROR_FILE_EXISTS :: 80;
ERROR_INVALID_PARAMETER :: 87;
ERROR_INSUFFICIENT_BUFFER :: 122;
ERROR_INVALID_NAME :: 123;
ERROR_ALREADY_EXISTS :: 183;
ERROR_ARITHMETIC_OVERFLOW :: 534;
ERROR_IO_PENDING :: 997;
ERROR_NO_UNICODE_TRANSLATION :: 1113;
SetLastError :: (error: DWORD) #foreign kernel32;

CP_UTF8 :: 65001;
MB_ERR_INVALID_CHARS :: 8;
WC_ERR_INVALID_CHARS :: 0x80;
MultiByteToWideChar :: (code_page: u32, flags: DWORD, src: *u8, bytes: s32, dest: *u16, units: s32) -> s32 #foreign kernel32;
WideCharToMultiByte :: (code_page: u32, flags: DWORD, src: *u16, units: s32, dest: *u8, bytes: s32, default_char: *u8, used_default: *BOOL) -> s32 #foreign kernel32;

GetCommandLineW :: () -> *u16 #foreign kernel32;
CommandLineToArgvW :: (line: *u16, argc: *s32) -> **u16 #foreign shell32;
LocalFree :: (memory: *void) -> *void #foreign kernel32;
GetModuleFileNameW :: (handle: HMODULE, buffer: *u16, capacity: DWORD) -> DWORD #foreign kernel32;
GetCurrentDirectoryW :: (capacity: DWORD, buffer: *u16) -> DWORD #foreign kernel32;
SetCurrentDirectoryW :: (path: *u16) -> BOOL #foreign kernel32;
GetFullPathNameW :: (path: *u16, capacity: DWORD, buffer: *u16, name: **u16) -> DWORD #foreign kernel32;
GetFinalPathNameByHandleW :: (file: HANDLE, buffer: *u16, capacity: DWORD, flags: DWORD) -> DWORD #foreign kernel32;

MEM_COMMIT :: 0x1000;
MEM_RESERVE :: 0x2000;
MEM_DECOMMIT :: 0x4000;
MEM_RELEASE :: 0x8000;
PAGE_NOACCESS :: 1;
PAGE_READWRITE :: 4;
VirtualAlloc :: (address: *void, size: size_t, allocation_type: DWORD, protection: DWORD) -> *void #foreign kernel32;
VirtualFree :: (address: *void, size: size_t, free_type: DWORD) -> BOOL #foreign kernel32;

SECURITY_ATTRIBUTES :: struct {
    nLength: DWORD;
    lpSecurityDescriptor: *void;
    bInheritHandle: BOOL;
}
OVERLAPPED :: struct {
    Internal, InternalHigh: u64;
    Offset, OffsetHigh: DWORD;
    #overlay(Offset) Pointer: *void;
    hEvent: HANDLE;
}
BY_HANDLE_FILE_INFORMATION :: struct {
    dwFileAttributes: DWORD;
    ftCreationTime, ftLastAccessTime, ftLastWriteTime: FILETIME;
    dwVolumeSerialNumber: DWORD;
    nFileSizeHigh, nFileSizeLow: DWORD;
    nNumberOfLinks: DWORD;
    nFileIndexHigh, nFileIndexLow: DWORD;
}
WIN32_FIND_DATAW :: struct {
    dwFileAttributes: DWORD;
    ftCreationTime, ftLastAccessTime, ftLastWriteTime: FILETIME;
    nFileSizeHigh, nFileSizeLow: DWORD;
    dwReserved0, dwReserved1: DWORD;
    cFileName: [260] u16;
    cAlternateFileName: [14] u16;
}

INVALID_HANDLE_VALUE :: cast(HANDLE) 0xffffffffffffffff;
INVALID_FILE_ATTRIBUTES : DWORD : 0xffffffff;
GENERIC_READ : DWORD : 0x80000000;
GENERIC_WRITE : DWORD : 0x40000000;
FILE_LIST_DIRECTORY :: 1;
FILE_APPEND_DATA :: 4;
FILE_READ_ATTRIBUTES :: 0x80;
FILE_SHARE_READ :: 1;
FILE_SHARE_WRITE :: 2;
FILE_SHARE_DELETE :: 4;
CREATE_NEW :: 1;
CREATE_ALWAYS :: 2;
OPEN_EXISTING :: 3;
OPEN_ALWAYS :: 4;
TRUNCATE_EXISTING :: 5;
FILE_ATTRIBUTE_READONLY :: 1;
FILE_ATTRIBUTE_HIDDEN :: 2;
FILE_ATTRIBUTE_DIRECTORY :: 0x10;
FILE_ATTRIBUTE_NORMAL :: 0x80;
FILE_ATTRIBUTE_REPARSE_POINT :: 0x400;
FILE_FLAG_OPEN_REPARSE_POINT :: 0x00200000;
FILE_FLAG_BACKUP_SEMANTICS :: 0x02000000;
FILE_FLAG_OVERLAPPED :: 0x40000000;
FILE_BEGIN :: 0;
FILE_CURRENT :: 1;

// CreateFileW and FindFirstFileW fail with INVALID_HANDLE_VALUE, not null.
// Find handles require FindClose; file handles require CloseHandle.
CreateFileW :: (name: *u16, access: DWORD, share: DWORD, security: *SECURITY_ATTRIBUTES, disposition: DWORD, flags: DWORD, template_file: HANDLE) -> HANDLE #foreign kernel32;
CloseHandle :: (handle: HANDLE) -> BOOL #foreign kernel32;
WriteFile :: (file: HANDLE, buffer: *void, to_write: DWORD, did_write: *DWORD, overlapped: *OVERLAPPED = null) -> BOOL #foreign kernel32;
FlushFileBuffers :: (file: HANDLE) -> BOOL #foreign kernel32;
GetFileSizeEx :: (file: HANDLE, size: *LARGE_INTEGER) -> BOOL #foreign kernel32;
SetFilePointerEx :: (file: HANDLE, distance: LARGE_INTEGER, new_position: *LARGE_INTEGER, move_method: DWORD) -> BOOL #foreign kernel32;
SetEndOfFile :: (file: HANDLE) -> BOOL #foreign kernel32;
GetFileInformationByHandle :: (file: HANDLE, info: *BY_HANDLE_FILE_INFORMATION) -> BOOL #foreign kernel32;
GetFileAttributesW :: (name: *u16) -> DWORD #foreign kernel32;
DeleteFileW :: (name: *u16) -> BOOL #foreign kernel32;
CreateDirectoryW :: (name: *u16, security: *SECURITY_ATTRIBUTES) -> BOOL #foreign kernel32;
RemoveDirectoryW :: (name: *u16) -> BOOL #foreign kernel32;
FindFirstFileW :: (pattern: *u16, data: *WIN32_FIND_DATAW) -> HANDLE #foreign kernel32;
FindNextFileW :: (search: HANDLE, data: *WIN32_FIND_DATAW) -> BOOL #foreign kernel32;
FindClose :: (search: HANDLE) -> BOOL #foreign kernel32;

FILE_NOTIFY_CHANGE_FILE_NAME :: 1;
FILE_NOTIFY_CHANGE_DIR_NAME :: 2;
FILE_NOTIFY_CHANGE_ATTRIBUTES :: 4;
FILE_NOTIFY_CHANGE_SIZE :: 8;
FILE_NOTIFY_CHANGE_LAST_WRITE :: 0x10;
FILE_NOTIFY_CHANGE_CREATION :: 0x40;
FILE_ACTION_ADDED :: 1;
FILE_ACTION_REMOVED :: 2;
FILE_ACTION_MODIFIED :: 3;
FILE_ACTION_RENAMED_OLD_NAME :: 4;
FILE_ACTION_RENAMED_NEW_NAME :: 5;
FILE_NOTIFY_INFORMATION :: struct {
    NextEntryOffset, Action, FileNameLength: DWORD;
    FileName: [1] u16;  // Variable tail. FileNameLength counts bytes, no terminator.
}
LPOVERLAPPED_COMPLETION_ROUTINE :: #type (error: DWORD, bytes: DWORD, overlapped: *OVERLAPPED) #c_call;
ReadDirectoryChangesW :: (directory: HANDLE, buffer: *void, bytes: DWORD, subtree: BOOL, filter: DWORD, returned: *DWORD, overlapped: *OVERLAPPED, completion: LPOVERLAPPED_COMPLETION_ROUTINE) -> BOOL #foreign kernel32;
GetOverlappedResult :: (file: HANDLE, overlapped: *OVERLAPPED, bytes: *DWORD, wait: BOOL) -> BOOL #foreign kernel32;
CancelIoEx :: (file: HANDLE, overlapped: *OVERLAPPED) -> BOOL #foreign kernel32;

// Native window lifetime and client geometry. Use the Ptr APIs for pointers;
// a LONG (including style bits) remains 32 bits on Win64.
GWLP_USERDATA :: GWL_USERDATA;
GWL_STYLE :: -16;
GWL_EXSTYLE :: -20;
WS_EX_LAYERED :: 0x00080000;
WS_VISIBLE :: 0x10000000;
WS_POPUP :: 0x80000000;
WS_CLIPSIBLINGS :: 0x04000000;
WS_CLIPCHILDREN :: 0x02000000;
SW_HIDE :: 0;
SW_RESTORE :: 9;
SWP_NOSIZE :: 1;
SWP_NOMOVE :: 2;
SWP_NOZORDER :: 4;
SWP_NOACTIVATE :: 0x10;
SWP_FRAMECHANGED :: 0x20;
HWND_TOP :: cast(HWND) 0;
HWND_TOPMOST :: cast(HWND) 0xffffffffffffffff;
HWND_NOTOPMOST :: cast(HWND) 0xfffffffffffffffe;
HWND_MESSAGE :: cast(HWND) 0xfffffffffffffffd;
SPI_GETWORKAREA :: 0x0030;
MONITOR_DEFAULTTONEAREST :: 2;
HMONITOR :: HANDLE;
MONITORINFO :: struct {
    cbSize: DWORD;
    rcMonitor, rcWork: RECT;
    dwFlags: DWORD;
}
CREATESTRUCTW :: struct {
    lpCreateParams: *void;
    hInstance: HINSTANCE;
    hMenu: HMENU;
    hwndParent: HWND;
    cy, cx, y, x, style: s32;
    lpszName, lpszClass: *u16;
    dwExStyle: DWORD;
}
ERROR_CLASS_ALREADY_EXISTS :: 1410;
GetCurrentThreadId :: () -> DWORD #foreign kernel32;
UnregisterClassW :: (class_name: *u16, instance: HINSTANCE) -> BOOL #foreign user32;
DestroyWindow :: (window: HWND) -> BOOL #foreign user32;
IsWindow :: (window: HWND) -> BOOL #foreign user32;
GetWindowLongPtrW :: (window: HWND, index: s32) -> s64 #foreign user32;
GetWindowLongW :: (window: HWND, index: s32) -> s32 #foreign user32;
SetWindowLongW :: (window: HWND, index: s32, value: s32) -> s32 #foreign user32;
SetWindowTextW :: (window: HWND, text: *u16) -> BOOL #foreign user32;
GetWindowRect :: (window: HWND, rect: *RECT) -> BOOL #foreign user32;
GetClientRect :: (window: HWND, rect: *RECT) -> BOOL #foreign user32;
SetWindowPos :: (window: HWND, after: HWND, x, y, width, height: s32, flags: u32) -> BOOL #foreign user32;
AdjustWindowRectEx :: (rect: *RECT, style: DWORD, menu: BOOL, ex_style: DWORD) -> BOOL #foreign user32;
SystemParametersInfoW :: (action, parameter: u32, data: *void, flags: u32) -> BOOL #foreign user32;
MonitorFromWindow :: (window: HWND, flags: DWORD) -> HMONITOR #foreign user32;
GetMonitorInfoW :: (monitor: HMONITOR, info: *MONITORINFO) -> BOOL #foreign user32;
PostQuitMessage :: (exit_code: s32) #foreign user32;
PostMessageW :: (window: HWND, message: u32, wParam: WPARAM, lParam: LPARAM) -> BOOL #foreign user32;
SendMessageW :: (window: HWND, message: u32, wParam: WPARAM, lParam: LPARAM) -> LRESULT #foreign user32;

// DPI awareness contexts are SDK pseudo-handles, not handles to close.
DPI_AWARENESS_CONTEXT :: HANDLE;
DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2 :: cast(DPI_AWARENESS_CONTEXT) 0xfffffffffffffffc;
USER_DEFAULT_SCREEN_DPI :: 96;
SetProcessDpiAwarenessContext :: (awareness: DPI_AWARENESS_CONTEXT) -> BOOL #foreign user32;
SetThreadDpiAwarenessContext :: (awareness: DPI_AWARENESS_CONTEXT) -> DPI_AWARENESS_CONTEXT #foreign user32;
GetDpiForWindow :: (window: HWND) -> u32 #foreign user32;
GetDpiForSystem :: () -> u32 #foreign user32;
AdjustWindowRectExForDpi :: (rect: *RECT, style: DWORD, menu: BOOL, ex_style: DWORD, dpi: u32) -> BOOL #foreign user32;

WM_CREATE :: 1;
WM_DESTROY :: 2;
WM_MOVE :: 3;
WM_SETFOCUS :: 7;
WM_KILLFOCUS :: 8;
WM_PAINT :: 0x000f;
WM_QUIT :: 0x0012;
WM_ERASEBKGND :: 0x0014;
WM_SETCURSOR :: 0x0020;
WM_NCCREATE :: 0x0081;
WM_NCDESTROY :: 0x0082;
WM_SYSCHAR :: 0x0106;
WM_UNICHAR :: 0x0109;
UNICODE_NOCHAR :: 0xffff;
WM_XBUTTONDOWN :: 0x020b;
WM_XBUTTONUP :: 0x020c;
WM_CAPTURECHANGED :: 0x0215;
WM_DROPFILES :: 0x0233;
WM_DPICHANGED :: 0x02e0;
SIZE_MINIMIZED :: 1;
HTCLIENT :: 1;
XBUTTON1 :: 1;
XBUTTON2 :: 2;
WHEEL_DELTA :: 120;
VK_SHIFT :: 0x10; VK_CONTROL :: 0x11; VK_MENU :: 0x12;
VK_PAUSE :: 0x13; VK_CAPITAL :: 0x14; VK_SNAPSHOT :: 0x2c; VK_INSERT :: 0x2d;
VK_LWIN :: 0x5b; VK_RWIN :: 0x5c; VK_APPS :: 0x5d;
VK_NUMPAD0 :: 0x60; VK_NUMPAD9 :: 0x69;
VK_MULTIPLY :: 0x6a; VK_ADD :: 0x6b; VK_SUBTRACT :: 0x6d; VK_DECIMAL :: 0x6e; VK_DIVIDE :: 0x6f;
VK_NUMLOCK :: 0x90; VK_SCROLL :: 0x91;
VK_OEM_1 :: 0xba; VK_OEM_PLUS :: 0xbb; VK_OEM_COMMA :: 0xbc; VK_OEM_MINUS :: 0xbd;
VK_OEM_PERIOD :: 0xbe; VK_OEM_2 :: 0xbf; VK_OEM_3 :: 0xc0;
VK_OEM_4 :: 0xdb; VK_OEM_5 :: 0xdc; VK_OEM_6 :: 0xdd; VK_OEM_7 :: 0xde;
MAPVK_VSC_TO_VK_EX :: 3;
GetKeyState :: (key: s32) -> s16 #foreign user32;
MapVirtualKeyW :: (code, mode: u32) -> u32 #foreign user32;
GetFocus :: () -> HWND #foreign user32;
GetCursorPos :: (point: *POINT) -> BOOL #foreign user32;
ScreenToClient :: (window: HWND, point: *POINT) -> BOOL #foreign user32;
SetCapture :: (window: HWND) -> HWND #foreign user32;
GetCapture :: () -> HWND #foreign user32;
ReleaseCapture :: () -> BOOL #foreign user32;
HDROP :: HANDLE;
DragQueryFileW :: (drop: HDROP, index: u32, path: *u16, capacity: u32) -> u32 #foreign shell32;
DragFinish :: (drop: HDROP) #foreign shell32;

// XInput returns its own status, not GetLastError().
ERROR_DEVICE_NOT_CONNECTED :: 1167;
XUSER_MAX_COUNT :: 4;
XINPUT_GAMEPAD_DPAD_UP :: 1;
XINPUT_GAMEPAD_DPAD_DOWN :: 2;
XINPUT_GAMEPAD_DPAD_LEFT :: 4;
XINPUT_GAMEPAD_DPAD_RIGHT :: 8;
XINPUT_GAMEPAD_START :: 0x10;
XINPUT_GAMEPAD_BACK :: 0x20;
XINPUT_GAMEPAD_LEFT_THUMB :: 0x40;
XINPUT_GAMEPAD_RIGHT_THUMB :: 0x80;
XINPUT_GAMEPAD_LEFT_SHOULDER :: 0x100;
XINPUT_GAMEPAD_RIGHT_SHOULDER :: 0x200;
XINPUT_GAMEPAD_A :: 0x1000;
XINPUT_GAMEPAD_B :: 0x2000;
XINPUT_GAMEPAD_X :: 0x4000;
XINPUT_GAMEPAD_Y :: 0x8000;
XINPUT_GAMEPAD_LEFT_THUMB_DEADZONE :: 7849;
XINPUT_GAMEPAD_RIGHT_THUMB_DEADZONE :: 8689;
XINPUT_GAMEPAD_TRIGGER_THRESHOLD :: 30;
XINPUT_GAMEPAD :: struct {
    wButtons: WORD;
    bLeftTrigger, bRightTrigger: u8;
    sThumbLX, sThumbLY, sThumbRX, sThumbRY: s16;
}
XINPUT_STATE :: struct { dwPacketNumber: DWORD; Gamepad: XINPUT_GAMEPAD; }
XInputGetState :: (user_index: DWORD, state: *XINPUT_STATE) -> DWORD #foreign xinput;

// Open with an owner HWND before EmptyClipboard. SetClipboardData takes
// ownership on success only; GetClipboardData returns a borrowed handle.
CF_DIB :: 8;
CF_UNICODETEXT :: 13;
GMEM_MOVEABLE :: 2;
GMEM_ZEROINIT :: 0x40;
HGLOBAL :: HANDLE;
GlobalAlloc :: (flags: u32, bytes: size_t) -> HGLOBAL #foreign kernel32;
GlobalLock :: (memory: HGLOBAL) -> *void #foreign kernel32;
GlobalSize :: (memory: HGLOBAL) -> size_t #foreign kernel32;
GlobalUnlock :: (memory: HGLOBAL) -> BOOL #foreign kernel32;
GlobalFree :: (memory: HGLOBAL) -> HGLOBAL #foreign kernel32;
OpenClipboard :: (owner: HWND) -> BOOL #foreign user32;
CloseClipboard :: () -> BOOL #foreign user32;
EmptyClipboard :: () -> BOOL #foreign user32;
IsClipboardFormatAvailable :: (format: u32) -> BOOL #foreign user32;
GetClipboardData :: (format: u32) -> HANDLE #foreign user32;
SetClipboardData :: (format: u32, data: HANDLE) -> HANDLE #foreign user32;

// WGL bootstrap. Choose and set a pixel format once per window. Unbind a
// current rendering context before deleting it. Cast resolved procedures
// to the exact #c_call signature before use.
HDC :: HANDLE;
HGLRC :: HANDLE;
PFD_DOUBLEBUFFER :: 1;
PFD_DRAW_TO_WINDOW :: 4;
PFD_SUPPORT_OPENGL :: 0x20;
PFD_TYPE_RGBA :: 0;
PFD_MAIN_PLANE :: 0;
PIXELFORMATDESCRIPTOR :: struct {
    nSize, nVersion: WORD;
    dwFlags: DWORD;
    iPixelType, cColorBits: u8;
    cRedBits, cRedShift, cGreenBits, cGreenShift, cBlueBits, cBlueShift: u8;
    cAlphaBits, cAlphaShift: u8;
    cAccumBits, cAccumRedBits, cAccumGreenBits, cAccumBlueBits, cAccumAlphaBits: u8;
    cDepthBits, cStencilBits, cAuxBuffers, iLayerType, bReserved: u8;
    dwLayerMask, dwVisibleMask, dwDamageMask: DWORD;
}
GetDC :: (window: HWND) -> HDC #foreign user32;
ReleaseDC :: (window: HWND, dc: HDC) -> s32 #foreign user32;
ChoosePixelFormat :: (dc: HDC, descriptor: *PIXELFORMATDESCRIPTOR) -> s32 #foreign gdi32;
DescribePixelFormat :: (dc: HDC, index: s32, bytes: u32, descriptor: *PIXELFORMATDESCRIPTOR) -> s32 #foreign gdi32;
GetPixelFormat :: (dc: HDC) -> s32 #foreign gdi32;
SetPixelFormat :: (dc: HDC, index: s32, descriptor: *PIXELFORMATDESCRIPTOR) -> BOOL #foreign gdi32;
SwapBuffers :: (dc: HDC) -> BOOL #foreign gdi32;
wglCreateContext :: (dc: HDC) -> HGLRC #foreign opengl32;
wglDeleteContext :: (rc: HGLRC) -> BOOL #foreign opengl32;
wglShareLists :: (source, destination: HGLRC) -> BOOL #foreign opengl32;
wglMakeCurrent :: (dc: HDC, rc: HGLRC) -> BOOL #foreign opengl32;
wglGetCurrentContext :: () -> HGLRC #foreign opengl32;
wglGetCurrentDC :: () -> HDC #foreign opengl32;
wglGetProcAddress :: (name: *u8) -> *void #foreign opengl32;
LoadLibraryA :: (name: *u8) -> HMODULE #foreign kernel32;
LoadLibraryW :: (name: *u16) -> HMODULE #foreign kernel32;
FreeLibrary :: (module: HMODULE) -> BOOL #foreign kernel32;
GetProcAddress :: (module: HMODULE, name: *u8) -> *void #foreign kernel32;

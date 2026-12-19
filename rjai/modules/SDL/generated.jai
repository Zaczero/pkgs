// Generated from SDL2 2.32.68 headers in the pinned Nix runtime package.
// Header-set SHA-256: 4e83a8ce713df3744f1b2f8096d5228492fc5bce8a153c1117e271efdbfccadc.
// Generation recipe and layout oracle: provider.md.

#if OS == .LINUX {
__LINUX__ :: cast(s32) 1;

SIZEOF_VOIDP :: cast(s32) 8;

HAVE_GCC_ATOMICS :: cast(s32) 1;

HAVE_LIBC :: cast(s32) 1;

STDC_HEADERS :: cast(s32) 1;
HAVE_CTYPE_H :: cast(s32) 1;
HAVE_FLOAT_H :: cast(s32) 1;
HAVE_INTTYPES_H :: cast(s32) 1;
HAVE_LIMITS_H :: cast(s32) 1;
HAVE_MATH_H :: cast(s32) 1;
HAVE_SIGNAL_H :: cast(s32) 1;
HAVE_STDARG_H :: cast(s32) 1;
HAVE_STDINT_H :: cast(s32) 1;
HAVE_STDIO_H :: cast(s32) 1;
HAVE_STDLIB_H :: cast(s32) 1;
HAVE_STRING_H :: cast(s32) 1;
HAVE_WCHAR_H :: cast(s32) 1;

HAVE_ABS :: cast(s32) 1;
HAVE_ACOS :: cast(s32) 1;
HAVE_ACOSF :: cast(s32) 1;
HAVE_ASIN :: cast(s32) 1;
HAVE_ASINF :: cast(s32) 1;
HAVE_ATAN :: cast(s32) 1;
HAVE_ATAN2 :: cast(s32) 1;
HAVE_ATAN2F :: cast(s32) 1;
HAVE_ATANF :: cast(s32) 1;
HAVE_ATOF :: cast(s32) 1;
HAVE_ATOI :: cast(s32) 1;
HAVE_BSEARCH :: cast(s32) 1;
HAVE_CALLOC :: cast(s32) 1;
HAVE_CEIL :: cast(s32) 1;
HAVE_CEILF :: cast(s32) 1;
HAVE_COPYSIGN :: cast(s32) 1;
HAVE_COPYSIGNF :: cast(s32) 1;
HAVE_COS :: cast(s32) 1;
HAVE_COSF :: cast(s32) 1;
HAVE_EXP :: cast(s32) 1;
HAVE_EXPF :: cast(s32) 1;
HAVE_FABS :: cast(s32) 1;
HAVE_FABSF :: cast(s32) 1;
HAVE_FLOOR :: cast(s32) 1;
HAVE_FLOORF :: cast(s32) 1;
HAVE_FMOD :: cast(s32) 1;
HAVE_FMODF :: cast(s32) 1;
HAVE_FREE :: cast(s32) 1;
HAVE_GETENV :: cast(s32) 1;
HAVE_LOG :: cast(s32) 1;
HAVE_LOG10 :: cast(s32) 1;
HAVE_LOG10F :: cast(s32) 1;
HAVE_LOGF :: cast(s32) 1;
HAVE_LROUND :: cast(s32) 1;
HAVE_LROUNDF :: cast(s32) 1;
HAVE_MALLOC :: cast(s32) 1;
HAVE_MEMCMP :: cast(s32) 1;
HAVE_MEMCPY :: cast(s32) 1;
HAVE_MEMMOVE :: cast(s32) 1;
HAVE_MEMSET :: cast(s32) 1;
HAVE_POW :: cast(s32) 1;
HAVE_POWF :: cast(s32) 1;
HAVE_QSORT :: cast(s32) 1;
HAVE_REALLOC :: cast(s32) 1;
HAVE_ROUND :: cast(s32) 1;
HAVE_ROUNDF :: cast(s32) 1;
HAVE_SCALBN :: cast(s32) 1;
HAVE_SCALBNF :: cast(s32) 1;
HAVE_SETJMP :: cast(s32) 1;
HAVE_SIN :: cast(s32) 1;
HAVE_SINF :: cast(s32) 1;
HAVE_SQRT :: cast(s32) 1;
HAVE_SQRTF :: cast(s32) 1;
HAVE_STRCHR :: cast(s32) 1;
HAVE_STRCMP :: cast(s32) 1;
HAVE_STRLEN :: cast(s32) 1;
HAVE_STRNCMP :: cast(s32) 1;
HAVE_STRRCHR :: cast(s32) 1;
HAVE_STRSTR :: cast(s32) 1;
HAVE_STRTOD :: cast(s32) 1;
HAVE_STRTOL :: cast(s32) 1;
HAVE_STRTOLL :: cast(s32) 1;
HAVE_STRTOUL :: cast(s32) 1;
HAVE_STRTOULL :: cast(s32) 1;
HAVE_TAN :: cast(s32) 1;
HAVE_TANF :: cast(s32) 1;
HAVE_TRUNC :: cast(s32) 1;
HAVE_TRUNCF :: cast(s32) 1;
HAVE_VSNPRINTF :: cast(s32) 1;
HAVE_VSSCANF :: cast(s32) 1;
HAVE_WCSCMP :: cast(s32) 1;
HAVE_WCSLEN :: cast(s32) 1;
HAVE_WCSNCMP :: cast(s32) 1;
HAVE_WCSSTR :: cast(s32) 1;

HAVE_ICONV_H :: cast(s32) 1;
HAVE_STRINGS_H :: cast(s32) 1;
HAVE_SYS_TYPES_H :: cast(s32) 1;

HAVE_CLOCK_GETTIME :: cast(s32) 1;
HAVE_DLOPEN :: cast(s32) 1;
HAVE_FSEEKO :: cast(s32) 1;
HAVE_ICONV :: cast(s32) 1;
HAVE_MPROTECT :: cast(s32) 1;
HAVE_NANOSLEEP :: cast(s32) 1;
HAVE_POLL :: cast(s32) 1;
HAVE_POSIX_FALLOCATE :: cast(s32) 1;
HAVE_PUTENV :: cast(s32) 1;
HAVE_SEM_TIMEDWAIT :: cast(s32) 1;
HAVE_SETENV :: cast(s32) 1;
HAVE_SIGACTION :: cast(s32) 1;
HAVE_STRCASECMP :: cast(s32) 1;
HAVE_STRNCASECMP :: cast(s32) 1;
HAVE_STRTOK_R :: cast(s32) 1;
HAVE_SYSCONF :: cast(s32) 1;
HAVE_UNSETENV :: cast(s32) 1;
HAVE_WCSCASECMP :: cast(s32) 1;
HAVE_WCSDUP :: cast(s32) 1;
HAVE__EXIT :: cast(s32) 1;

HAVE_O_CLOEXEC :: cast(s32) 1;

HAVE_ALLOCA_H :: cast(s32) 1;
HAVE_MALLOC_H :: cast(s32) 1;
HAVE_MEMORY_H :: cast(s32) 1;

HAVE_ALLOCA :: cast(s32) 1;
HAVE_BCOPY :: cast(s32) 1;
HAVE_INDEX :: cast(s32) 1;
HAVE_RINDEX :: cast(s32) 1;

HAVE_GETAUXVAL :: cast(s32) 1;
HAVE_STRCASESTR :: cast(s32) 1;
HAVE_PTHREAD_SETNAME_NP :: cast(s32) 1;

HAVE_MEMFD_CREATE :: cast(s32) 1;

HAVE_LINUX_INPUT_H :: cast(s32) 1;
HAVE_SYS_INOTIFY_H :: cast(s32) 1;
HAVE_INOTIFY_INIT :: cast(s32) 1;
HAVE_INOTIFY_INIT1 :: cast(s32) 1;

HAVE_DBUS_DBUS_H :: cast(s32) 1;
HAVE_LIBUDEV_H :: cast(s32) 1;

HAVE_FOPEN64 :: cast(s32) 1;
HAVE_FSEEKO64 :: cast(s32) 1;

HAVE_IMMINTRIN_H :: cast(s32) 1;

DYNAPI_NEEDS_DLOPEN :: cast(s32) 1;
SDL_FILESYSTEM_UNIX :: cast(s32) 1;
SDL_LOADSO_DLOPEN :: cast(s32) 1;
SDL_THREAD_PTHREAD :: cast(s32) 1;
SDL_TIMER_UNIX :: cast(s32) 1;

SDL_VIDEO_DRIVER_X11 :: cast(s32) 1;

SDL_VIDEO_DRIVER_X11_XINPUT2 :: cast(s32) 1;

HAVE_LIBDECOR_H :: cast(s32) 1;
SDL_VIDEO_DRIVER_KMSDRM :: cast(s32) 1;
SDL_VIDEO_DRIVER_WAYLAND :: cast(s32) 1;

SDL_AUDIO_DRIVER_ALSA :: cast(s32) 1;
SDL_AUDIO_DRIVER_OSS :: cast(s32) 1;
SDL_AUDIO_DRIVER_PULSEAUDIO :: cast(s32) 1;

SDL_INPUT_LINUXEV :: cast(s32) 1;
SDL_INPUT_LINUXKD :: cast(s32) 1;
SDL_JOYSTICK_LINUX :: cast(s32) 1;
SDL_HAPTIC_LINUX :: cast(s32) 1;
SDL_POWER_LINUX :: cast(s32) 1;
SDL_THREAD_PTHREAD_RECURSIVE_MUTEX :: cast(s32) 1;
SDL_UDEV_DYNAMIC :: "libudev.so.1";
SDL_USE_IME :: cast(s32) 1;

SDL_VIDEO_OPENGL :: cast(s32) 1;
SDL_VIDEO_OPENGL_ES :: cast(s32) 1;
SDL_VIDEO_OPENGL_ES2 :: cast(s32) 1;
SDL_VIDEO_OPENGL_GLX :: cast(s32) 1;

SDL_VIDEO_OPENGL_EGL :: cast(s32) 1;

SDL_VIDEO_VULKAN :: cast(s32) 1;
}

SDL_SIZE_MAX :: cast(u64) 0xffffffffffffffff;

SDL_MAX_SINT8 :: cast(Sint8) 127;
SDL_MIN_SINT8 :: cast(Sint8) -128;

SDL_MAX_UINT8 :: cast(Uint8) 0xff;
SDL_MIN_UINT8 :: cast(Uint8) 0x0;

SDL_MAX_SINT16 :: cast(Sint16) 32767;
SDL_MIN_SINT16 :: cast(Sint16) -32768;

SDL_MAX_UINT16 :: cast(Uint16) 0xffff;
SDL_MIN_UINT16 :: cast(Uint16) 0x0;

SDL_MAX_SINT32 :: cast(Sint32) 2147483647;
SDL_MIN_SINT32 :: cast(Sint32) -2147483648;

SDL_MAX_UINT32 :: cast(Uint32) 0xffffffff;
SDL_MIN_UINT32 :: cast(Uint32) 0x0;

SDL_MAX_SINT64 :: cast(Sint64) 9223372036854775807;
SDL_MIN_SINT64 :: cast(Sint64) (-9223372036854775807 - 1);

SDL_MAX_UINT64 :: cast(Uint64) 0xffffffffffffffff;
SDL_MIN_UINT64 :: cast(Uint64) 0x0;

SDL_FLT_EPSILON :: 0h34000000;

#if OS == .LINUX {
SDL_PRIs64 :: "ld";

SDL_PRIu64 :: "lu";

SDL_PRIx64 :: "lx";

SDL_PRIX64 :: "lX";
} else {
SDL_PRIs64 :: "lld";
SDL_PRIu64 :: "llu";
SDL_PRIx64 :: "llx";
SDL_PRIX64 :: "llX";
}

SDL_PRIs32 :: "d";

SDL_PRIu32 :: "u";

SDL_PRIx32 :: "x";

SDL_PRIX32 :: "X";

SDL_ASSERT_LEVEL :: cast(s32) 2;

SDL_NULL_WHILE_LOOP_CONDITION :: cast(s32) 0;

SDL_assert_state :: SDL_AssertState;
SDL_assert_data :: SDL_AssertData;

SDL_LIL_ENDIAN :: cast(s32) 1234;
SDL_BIG_ENDIAN :: cast(s32) 4321;

SDL_BYTEORDER :: cast(s32) 1234;

SDL_FLOATWORDORDER :: SDL_BYTEORDER;

SDL_MUTEX_TIMEDOUT :: cast(s32) 1;

SDL_MUTEX_MAXWAIT :: cast(u32) 0xffffffff;

SDL_RWOPS_UNKNOWN :: cast(u32) 0x0;
SDL_RWOPS_WINFILE :: cast(u32) 0x1;
SDL_RWOPS_STDFILE :: cast(u32) 0x2;
SDL_RWOPS_JNIFILE :: cast(u32) 0x3;
SDL_RWOPS_MEMORY :: cast(u32) 0x4;
SDL_RWOPS_MEMORY_RO :: cast(u32) 0x5;

RW_SEEK_SET :: cast(s32) 0;
RW_SEEK_CUR :: cast(s32) 1;
RW_SEEK_END :: cast(s32) 2;

SDL_AUDIO_MASK_BITSIZE :: cast(s32) 255;
SDL_AUDIO_MASK_DATATYPE :: cast(s32) 256;
SDL_AUDIO_MASK_ENDIAN :: cast(s32) 4096;
SDL_AUDIO_MASK_SIGNED :: cast(s32) 32768;

AUDIO_U8 :: cast(s32) 8;
AUDIO_S8 :: cast(s32) 32776;
AUDIO_U16LSB :: cast(s32) 16;
AUDIO_S16LSB :: cast(s32) 32784;
AUDIO_U16MSB :: cast(s32) 4112;
AUDIO_S16MSB :: cast(s32) 36880;
AUDIO_U16 :: AUDIO_U16LSB;
AUDIO_S16 :: AUDIO_S16LSB;

AUDIO_S32LSB :: cast(s32) 32800;
AUDIO_S32MSB :: cast(s32) 36896;
AUDIO_S32 :: AUDIO_S32LSB;

AUDIO_F32LSB :: cast(s32) 33056;
AUDIO_F32MSB :: cast(s32) 37152;
AUDIO_F32 :: AUDIO_F32LSB;

AUDIO_U16SYS :: AUDIO_U16LSB;
AUDIO_S16SYS :: AUDIO_S16LSB;
AUDIO_S32SYS :: AUDIO_S32LSB;
AUDIO_F32SYS :: AUDIO_F32LSB;

SDL_AUDIO_ALLOW_FREQUENCY_CHANGE :: cast(s32) 1;
SDL_AUDIO_ALLOW_FORMAT_CHANGE :: cast(s32) 2;
SDL_AUDIO_ALLOW_CHANNELS_CHANGE :: cast(s32) 4;
SDL_AUDIO_ALLOW_SAMPLES_CHANGE :: cast(s32) 8;
SDL_AUDIO_ALLOW_ANY_CHANGE :: cast(s32) 15;

SDL_AUDIOCVT_MAX_FILTERS :: cast(s32) 9;

SDL_MIX_MAXVOLUME :: cast(s32) 128;

SDL_CACHELINE_SIZE :: cast(s32) 128;

SDL_ALPHA_OPAQUE :: cast(s32) 255;
SDL_ALPHA_TRANSPARENT :: cast(s32) 0;

SDL_Colour :: SDL_Color;

SDL_SWSURFACE :: cast(s32) 0;
SDL_PREALLOC :: cast(s32) 1;
SDL_RLEACCEL :: cast(s32) 2;
SDL_DONTFREE :: cast(s32) 4;
SDL_SIMD_ALIGNED :: cast(s32) 8;

SDL_WINDOWPOS_UNDEFINED_MASK :: cast(u32) 0x1fff0000;

SDL_WINDOWPOS_CENTERED_MASK :: cast(u32) 0x2fff0000;

SDLK_SCANCODE_MASK :: cast(s32) 1073741824;

SDL_BUTTON_LEFT :: cast(s32) 1;
SDL_BUTTON_MIDDLE :: cast(s32) 2;
SDL_BUTTON_RIGHT :: cast(s32) 3;
SDL_BUTTON_X1 :: cast(s32) 4;
SDL_BUTTON_X2 :: cast(s32) 5;

SDL_IPHONE_MAX_GFORCE :: 0h4014000000000000;

SDL_VIRTUAL_JOYSTICK_DESC_VERSION :: cast(s32) 1;

SDL_JOYSTICK_AXIS_MAX :: cast(s32) 32767;
SDL_JOYSTICK_AXIS_MIN :: cast(s32) -32768;

SDL_HAT_CENTERED :: cast(s32) 0;
SDL_HAT_UP :: cast(s32) 1;
SDL_HAT_RIGHT :: cast(s32) 2;
SDL_HAT_DOWN :: cast(s32) 4;
SDL_HAT_LEFT :: cast(s32) 8;
SDL_HAT_RIGHTUP :: cast(s32) 3;
SDL_HAT_RIGHTDOWN :: cast(s32) 6;
SDL_HAT_LEFTUP :: cast(s32) 9;
SDL_HAT_LEFTDOWN :: cast(s32) 12;

SDL_STANDARD_GRAVITY :: 0h411ce80a;

SDL_TOUCH_MOUSEID :: cast(Uint32) 0xffffffff;

SDL_MOUSE_TOUCHID :: cast(Sint64) -1;

SDL_RELEASED :: cast(s32) 0;
SDL_PRESSED :: cast(s32) 1;

SDL_TEXTEDITINGEVENT_TEXT_SIZE :: cast(s32) 32;

SDL_TEXTINPUTEVENT_TEXT_SIZE :: cast(s32) 32;

SDL_QUERY :: cast(s32) -1;
SDL_IGNORE :: cast(s32) 0;
SDL_DISABLE :: cast(s32) 0;
SDL_ENABLE :: cast(s32) 1;

SDL_HAPTIC_CONSTANT :: cast(u32) 0x1;

SDL_HAPTIC_SINE :: cast(u32) 0x2;

SDL_HAPTIC_LEFTRIGHT :: cast(u32) 0x4;

SDL_HAPTIC_TRIANGLE :: cast(u32) 0x8;

SDL_HAPTIC_SAWTOOTHUP :: cast(u32) 0x10;

SDL_HAPTIC_SAWTOOTHDOWN :: cast(u32) 0x20;

SDL_HAPTIC_RAMP :: cast(u32) 0x40;

SDL_HAPTIC_SPRING :: cast(u32) 0x80;

SDL_HAPTIC_DAMPER :: cast(u32) 0x100;

SDL_HAPTIC_INERTIA :: cast(u32) 0x200;

SDL_HAPTIC_FRICTION :: cast(u32) 0x400;

SDL_HAPTIC_CUSTOM :: cast(u32) 0x800;

SDL_HAPTIC_GAIN :: cast(u32) 0x1000;

SDL_HAPTIC_AUTOCENTER :: cast(u32) 0x2000;

SDL_HAPTIC_STATUS :: cast(u32) 0x4000;

SDL_HAPTIC_PAUSE :: cast(u32) 0x8000;

SDL_HAPTIC_POLAR :: cast(s32) 0;

SDL_HAPTIC_CARTESIAN :: cast(s32) 1;

SDL_HAPTIC_SPHERICAL :: cast(s32) 2;

SDL_HAPTIC_STEERING_AXIS :: cast(s32) 3;

SDL_HAPTIC_INFINITY :: cast(u32) 0xffffffff;

SDL_HINT_ACCELEROMETER_AS_JOYSTICK :: "SDL_ACCELEROMETER_AS_JOYSTICK";

SDL_HINT_ALLOW_ALT_TAB_WHILE_GRABBED :: "SDL_ALLOW_ALT_TAB_WHILE_GRABBED";

SDL_HINT_ALLOW_TOPMOST :: "SDL_ALLOW_TOPMOST";

SDL_HINT_ANDROID_APK_EXPANSION_MAIN_FILE_VERSION :: "SDL_ANDROID_APK_EXPANSION_MAIN_FILE_VERSION";

SDL_HINT_ANDROID_APK_EXPANSION_PATCH_FILE_VERSION :: "SDL_ANDROID_APK_EXPANSION_PATCH_FILE_VERSION";

SDL_HINT_ANDROID_BLOCK_ON_PAUSE :: "SDL_ANDROID_BLOCK_ON_PAUSE";

SDL_HINT_ANDROID_BLOCK_ON_PAUSE_PAUSEAUDIO :: "SDL_ANDROID_BLOCK_ON_PAUSE_PAUSEAUDIO";

SDL_HINT_ANDROID_TRAP_BACK_BUTTON :: "SDL_ANDROID_TRAP_BACK_BUTTON";

SDL_HINT_APP_NAME :: "SDL_APP_NAME";

SDL_HINT_APPLE_TV_CONTROLLER_UI_EVENTS :: "SDL_APPLE_TV_CONTROLLER_UI_EVENTS";

SDL_HINT_APPLE_TV_REMOTE_ALLOW_ROTATION :: "SDL_APPLE_TV_REMOTE_ALLOW_ROTATION";

SDL_HINT_AUDIO_CATEGORY :: "SDL_AUDIO_CATEGORY";

SDL_HINT_AUDIO_DEVICE_APP_NAME :: "SDL_AUDIO_DEVICE_APP_NAME";

SDL_HINT_AUDIO_DEVICE_STREAM_NAME :: "SDL_AUDIO_DEVICE_STREAM_NAME";

SDL_HINT_AUDIO_DEVICE_STREAM_ROLE :: "SDL_AUDIO_DEVICE_STREAM_ROLE";

SDL_HINT_AUDIO_RESAMPLING_MODE :: "SDL_AUDIO_RESAMPLING_MODE";

SDL_HINT_AUTO_UPDATE_JOYSTICKS :: "SDL_AUTO_UPDATE_JOYSTICKS";

SDL_HINT_AUTO_UPDATE_SENSORS :: "SDL_AUTO_UPDATE_SENSORS";

SDL_HINT_BMP_SAVE_LEGACY_FORMAT :: "SDL_BMP_SAVE_LEGACY_FORMAT";

SDL_HINT_DISPLAY_USABLE_BOUNDS :: "SDL_DISPLAY_USABLE_BOUNDS";

SDL_HINT_EMSCRIPTEN_ASYNCIFY :: "SDL_EMSCRIPTEN_ASYNCIFY";

SDL_HINT_EMSCRIPTEN_KEYBOARD_ELEMENT :: "SDL_EMSCRIPTEN_KEYBOARD_ELEMENT";

SDL_HINT_ENABLE_SCREEN_KEYBOARD :: "SDL_ENABLE_SCREEN_KEYBOARD";

SDL_HINT_EVENT_LOGGING :: "SDL_EVENT_LOGGING";

SDL_HINT_FORCE_RAISEWINDOW :: "SDL_HINT_FORCE_RAISEWINDOW";

SDL_HINT_FRAMEBUFFER_ACCELERATION :: "SDL_FRAMEBUFFER_ACCELERATION";

SDL_HINT_GAMECONTROLLERCONFIG :: "SDL_GAMECONTROLLERCONFIG";

SDL_HINT_GAMECONTROLLERCONFIG_FILE :: "SDL_GAMECONTROLLERCONFIG_FILE";

SDL_HINT_GAMECONTROLLERTYPE :: "SDL_GAMECONTROLLERTYPE";

SDL_HINT_GAMECONTROLLER_IGNORE_DEVICES :: "SDL_GAMECONTROLLER_IGNORE_DEVICES";

SDL_HINT_GAMECONTROLLER_IGNORE_DEVICES_EXCEPT :: "SDL_GAMECONTROLLER_IGNORE_DEVICES_EXCEPT";

SDL_HINT_GAMECONTROLLER_USE_BUTTON_LABELS :: "SDL_GAMECONTROLLER_USE_BUTTON_LABELS";

SDL_HINT_GRAB_KEYBOARD :: "SDL_GRAB_KEYBOARD";

SDL_HINT_HIDAPI_IGNORE_DEVICES :: "SDL_HIDAPI_IGNORE_DEVICES";

SDL_HINT_IDLE_TIMER_DISABLED :: "SDL_IOS_IDLE_TIMER_DISABLED";

SDL_HINT_IME_INTERNAL_EDITING :: "SDL_IME_INTERNAL_EDITING";

SDL_HINT_IME_SHOW_UI :: "SDL_IME_SHOW_UI";

SDL_HINT_IME_SUPPORT_EXTENDED_TEXT :: "SDL_IME_SUPPORT_EXTENDED_TEXT";

SDL_HINT_IOS_HIDE_HOME_INDICATOR :: "SDL_IOS_HIDE_HOME_INDICATOR";

SDL_HINT_JOYSTICK_ALLOW_BACKGROUND_EVENTS :: "SDL_JOYSTICK_ALLOW_BACKGROUND_EVENTS";

SDL_HINT_JOYSTICK_ARCADESTICK_DEVICES :: "SDL_JOYSTICK_ARCADESTICK_DEVICES";

SDL_HINT_JOYSTICK_ARCADESTICK_DEVICES_EXCLUDED :: "SDL_JOYSTICK_ARCADESTICK_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_BLACKLIST_DEVICES :: "SDL_JOYSTICK_BLACKLIST_DEVICES";

SDL_HINT_JOYSTICK_BLACKLIST_DEVICES_EXCLUDED :: "SDL_JOYSTICK_BLACKLIST_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_FLIGHTSTICK_DEVICES :: "SDL_JOYSTICK_FLIGHTSTICK_DEVICES";

SDL_HINT_JOYSTICK_FLIGHTSTICK_DEVICES_EXCLUDED :: "SDL_JOYSTICK_FLIGHTSTICK_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_GAMECUBE_DEVICES :: "SDL_JOYSTICK_GAMECUBE_DEVICES";

SDL_HINT_JOYSTICK_GAMECUBE_DEVICES_EXCLUDED :: "SDL_JOYSTICK_GAMECUBE_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_HIDAPI :: "SDL_JOYSTICK_HIDAPI";

SDL_HINT_JOYSTICK_HIDAPI_8BITDO :: "SDL_JOYSTICK_HIDAPI_8BITDO";

SDL_HINT_JOYSTICK_HIDAPI_GAMECUBE :: "SDL_JOYSTICK_HIDAPI_GAMECUBE";

SDL_HINT_JOYSTICK_GAMECUBE_RUMBLE_BRAKE :: "SDL_JOYSTICK_GAMECUBE_RUMBLE_BRAKE";

SDL_HINT_JOYSTICK_HIDAPI_JOY_CONS :: "SDL_JOYSTICK_HIDAPI_JOY_CONS";

SDL_HINT_JOYSTICK_HIDAPI_COMBINE_JOY_CONS :: "SDL_JOYSTICK_HIDAPI_COMBINE_JOY_CONS";

SDL_HINT_JOYSTICK_HIDAPI_VERTICAL_JOY_CONS :: "SDL_JOYSTICK_HIDAPI_VERTICAL_JOY_CONS";

SDL_HINT_JOYSTICK_HIDAPI_LUNA :: "SDL_JOYSTICK_HIDAPI_LUNA";

SDL_HINT_JOYSTICK_HIDAPI_NINTENDO_CLASSIC :: "SDL_JOYSTICK_HIDAPI_NINTENDO_CLASSIC";

SDL_HINT_JOYSTICK_HIDAPI_SHIELD :: "SDL_JOYSTICK_HIDAPI_SHIELD";

SDL_HINT_JOYSTICK_HIDAPI_PS3 :: "SDL_JOYSTICK_HIDAPI_PS3";

SDL_HINT_JOYSTICK_HIDAPI_PS4 :: "SDL_JOYSTICK_HIDAPI_PS4";

SDL_HINT_JOYSTICK_HIDAPI_PS4_RUMBLE :: "SDL_JOYSTICK_HIDAPI_PS4_RUMBLE";

SDL_HINT_JOYSTICK_HIDAPI_PS5 :: "SDL_JOYSTICK_HIDAPI_PS5";

SDL_HINT_JOYSTICK_HIDAPI_PS5_PLAYER_LED :: "SDL_JOYSTICK_HIDAPI_PS5_PLAYER_LED";

SDL_HINT_JOYSTICK_HIDAPI_PS5_RUMBLE :: "SDL_JOYSTICK_HIDAPI_PS5_RUMBLE";

SDL_HINT_JOYSTICK_HIDAPI_STADIA :: "SDL_JOYSTICK_HIDAPI_STADIA";

SDL_HINT_JOYSTICK_HIDAPI_STEAM :: "SDL_JOYSTICK_HIDAPI_STEAM";

SDL_HINT_JOYSTICK_HIDAPI_STEAMDECK :: "SDL_JOYSTICK_HIDAPI_STEAMDECK";

SDL_HINT_JOYSTICK_HIDAPI_SWITCH :: "SDL_JOYSTICK_HIDAPI_SWITCH";

SDL_HINT_JOYSTICK_HIDAPI_SWITCH_HOME_LED :: "SDL_JOYSTICK_HIDAPI_SWITCH_HOME_LED";

SDL_HINT_JOYSTICK_HIDAPI_JOYCON_HOME_LED :: "SDL_JOYSTICK_HIDAPI_JOYCON_HOME_LED";

SDL_HINT_JOYSTICK_HIDAPI_SWITCH_PLAYER_LED :: "SDL_JOYSTICK_HIDAPI_SWITCH_PLAYER_LED";

SDL_HINT_JOYSTICK_HIDAPI_WII :: "SDL_JOYSTICK_HIDAPI_WII";

SDL_HINT_JOYSTICK_HIDAPI_WII_PLAYER_LED :: "SDL_JOYSTICK_HIDAPI_WII_PLAYER_LED";

SDL_HINT_JOYSTICK_HIDAPI_XBOX :: "SDL_JOYSTICK_HIDAPI_XBOX";

SDL_HINT_JOYSTICK_HIDAPI_XBOX_360 :: "SDL_JOYSTICK_HIDAPI_XBOX_360";

SDL_HINT_JOYSTICK_HIDAPI_XBOX_360_PLAYER_LED :: "SDL_JOYSTICK_HIDAPI_XBOX_360_PLAYER_LED";

SDL_HINT_JOYSTICK_HIDAPI_XBOX_360_WIRELESS :: "SDL_JOYSTICK_HIDAPI_XBOX_360_WIRELESS";

SDL_HINT_JOYSTICK_HIDAPI_XBOX_ONE :: "SDL_JOYSTICK_HIDAPI_XBOX_ONE";

SDL_HINT_JOYSTICK_HIDAPI_XBOX_ONE_HOME_LED :: "SDL_JOYSTICK_HIDAPI_XBOX_ONE_HOME_LED";

SDL_HINT_JOYSTICK_IOKIT :: "SDL_JOYSTICK_IOKIT";

SDL_HINT_JOYSTICK_MFI :: "SDL_JOYSTICK_MFI";

SDL_HINT_JOYSTICK_RAWINPUT :: "SDL_JOYSTICK_RAWINPUT";

SDL_HINT_JOYSTICK_RAWINPUT_CORRELATE_XINPUT :: "SDL_JOYSTICK_RAWINPUT_CORRELATE_XINPUT";

SDL_HINT_JOYSTICK_ROG_CHAKRAM :: "SDL_JOYSTICK_ROG_CHAKRAM";

SDL_HINT_JOYSTICK_THREAD :: "SDL_JOYSTICK_THREAD";

SDL_HINT_JOYSTICK_THROTTLE_DEVICES :: "SDL_JOYSTICK_THROTTLE_DEVICES";

SDL_HINT_JOYSTICK_THROTTLE_DEVICES_EXCLUDED :: "SDL_JOYSTICK_THROTTLE_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_WGI :: "SDL_JOYSTICK_WGI";

SDL_HINT_JOYSTICK_WHEEL_DEVICES :: "SDL_JOYSTICK_WHEEL_DEVICES";

SDL_HINT_JOYSTICK_WHEEL_DEVICES_EXCLUDED :: "SDL_JOYSTICK_WHEEL_DEVICES_EXCLUDED";

SDL_HINT_JOYSTICK_ZERO_CENTERED_DEVICES :: "SDL_JOYSTICK_ZERO_CENTERED_DEVICES";

SDL_HINT_KMSDRM_REQUIRE_DRM_MASTER :: "SDL_KMSDRM_REQUIRE_DRM_MASTER";

SDL_HINT_JOYSTICK_DEVICE :: "SDL_JOYSTICK_DEVICE";

SDL_HINT_JOYSTICK_HAPTIC_AXES :: "SDL_JOYSTICK_HAPTIC_AXES";

SDL_HINT_LINUX_DIGITAL_HATS :: "SDL_LINUX_DIGITAL_HATS";

SDL_HINT_LINUX_HAT_DEADZONES :: "SDL_LINUX_HAT_DEADZONES";

SDL_HINT_LINUX_JOYSTICK_CLASSIC :: "SDL_LINUX_JOYSTICK_CLASSIC";

SDL_HINT_LINUX_JOYSTICK_DEADZONES :: "SDL_LINUX_JOYSTICK_DEADZONES";

SDL_HINT_LOGGING :: "SDL_LOGGING";

SDL_HINT_MAC_BACKGROUND_APP :: "SDL_MAC_BACKGROUND_APP";

SDL_HINT_MAC_CTRL_CLICK_EMULATE_RIGHT_CLICK :: "SDL_MAC_CTRL_CLICK_EMULATE_RIGHT_CLICK";

SDL_HINT_MAC_OPENGL_ASYNC_DISPATCH :: "SDL_MAC_OPENGL_ASYNC_DISPATCH";

SDL_HINT_MOUSE_DOUBLE_CLICK_RADIUS :: "SDL_MOUSE_DOUBLE_CLICK_RADIUS";

SDL_HINT_MOUSE_DOUBLE_CLICK_TIME :: "SDL_MOUSE_DOUBLE_CLICK_TIME";

SDL_HINT_MOUSE_FOCUS_CLICKTHROUGH :: "SDL_MOUSE_FOCUS_CLICKTHROUGH";

SDL_HINT_MOUSE_NORMAL_SPEED_SCALE :: "SDL_MOUSE_NORMAL_SPEED_SCALE";

SDL_HINT_MOUSE_RELATIVE_MODE_CENTER :: "SDL_MOUSE_RELATIVE_MODE_CENTER";

SDL_HINT_MOUSE_RELATIVE_MODE_WARP :: "SDL_MOUSE_RELATIVE_MODE_WARP";

SDL_HINT_MOUSE_RELATIVE_SCALING :: "SDL_MOUSE_RELATIVE_SCALING";

SDL_HINT_MOUSE_RELATIVE_SPEED_SCALE :: "SDL_MOUSE_RELATIVE_SPEED_SCALE";

SDL_HINT_MOUSE_RELATIVE_SYSTEM_SCALE :: "SDL_MOUSE_RELATIVE_SYSTEM_SCALE";

SDL_HINT_MOUSE_RELATIVE_WARP_MOTION :: "SDL_MOUSE_RELATIVE_WARP_MOTION";

SDL_HINT_MOUSE_RELATIVE_CURSOR_VISIBLE :: "SDL_MOUSE_RELATIVE_CURSOR_VISIBLE";

SDL_HINT_MOUSE_TOUCH_EVENTS :: "SDL_MOUSE_TOUCH_EVENTS";

SDL_HINT_MOUSE_AUTO_CAPTURE :: "SDL_MOUSE_AUTO_CAPTURE";

SDL_HINT_NO_SIGNAL_HANDLERS :: "SDL_NO_SIGNAL_HANDLERS";

SDL_HINT_OPENGL_ES_DRIVER :: "SDL_OPENGL_ES_DRIVER";

SDL_HINT_ORIENTATIONS :: "SDL_IOS_ORIENTATIONS";

SDL_HINT_POLL_SENTINEL :: "SDL_POLL_SENTINEL";

SDL_HINT_PREFERRED_LOCALES :: "SDL_PREFERRED_LOCALES";

SDL_HINT_QTWAYLAND_CONTENT_ORIENTATION :: "SDL_QTWAYLAND_CONTENT_ORIENTATION";

SDL_HINT_QTWAYLAND_WINDOW_FLAGS :: "SDL_QTWAYLAND_WINDOW_FLAGS";

SDL_HINT_RENDER_BATCHING :: "SDL_RENDER_BATCHING";

SDL_HINT_RENDER_LINE_METHOD :: "SDL_RENDER_LINE_METHOD";

SDL_HINT_RENDER_DIRECT3D11_DEBUG :: "SDL_RENDER_DIRECT3D11_DEBUG";

SDL_HINT_RENDER_DIRECT3D_THREADSAFE :: "SDL_RENDER_DIRECT3D_THREADSAFE";

SDL_HINT_RENDER_DRIVER :: "SDL_RENDER_DRIVER";

SDL_HINT_RENDER_LOGICAL_SIZE_MODE :: "SDL_RENDER_LOGICAL_SIZE_MODE";

SDL_HINT_RENDER_OPENGL_SHADERS :: "SDL_RENDER_OPENGL_SHADERS";

SDL_HINT_RENDER_SCALE_QUALITY :: "SDL_RENDER_SCALE_QUALITY";

SDL_HINT_RENDER_VSYNC :: "SDL_RENDER_VSYNC";

SDL_HINT_RENDER_METAL_PREFER_LOW_POWER_DEVICE :: "SDL_RENDER_METAL_PREFER_LOW_POWER_DEVICE";

SDL_HINT_ROG_GAMEPAD_MICE :: "SDL_ROG_GAMEPAD_MICE";

SDL_HINT_ROG_GAMEPAD_MICE_EXCLUDED :: "SDL_ROG_GAMEPAD_MICE_EXCLUDED";

SDL_HINT_PS2_GS_WIDTH :: "SDL_PS2_GS_WIDTH";

SDL_HINT_PS2_GS_HEIGHT :: "SDL_PS2_GS_HEIGHT";

SDL_HINT_PS2_GS_PROGRESSIVE :: "SDL_PS2_GS_PROGRESSIVE";

SDL_HINT_PS2_GS_MODE :: "SDL_PS2_GS_MODE";

SDL_HINT_PS2_DYNAMIC_VSYNC :: "SDL_PS2_DYNAMIC_VSYNC";

SDL_HINT_RETURN_KEY_HIDES_IME :: "SDL_RETURN_KEY_HIDES_IME";

SDL_HINT_RPI_VIDEO_LAYER :: "SDL_RPI_VIDEO_LAYER";

SDL_HINT_SCREENSAVER_INHIBIT_ACTIVITY_NAME :: "SDL_SCREENSAVER_INHIBIT_ACTIVITY_NAME";

SDL_HINT_THREAD_FORCE_REALTIME_TIME_CRITICAL :: "SDL_THREAD_FORCE_REALTIME_TIME_CRITICAL";

SDL_HINT_THREAD_PRIORITY_POLICY :: "SDL_THREAD_PRIORITY_POLICY";

SDL_HINT_THREAD_STACK_SIZE :: "SDL_THREAD_STACK_SIZE";

SDL_HINT_TIMER_RESOLUTION :: "SDL_TIMER_RESOLUTION";

SDL_HINT_TOUCH_MOUSE_EVENTS :: "SDL_TOUCH_MOUSE_EVENTS";

SDL_HINT_VITA_TOUCH_MOUSE_DEVICE :: "SDL_HINT_VITA_TOUCH_MOUSE_DEVICE";

SDL_HINT_TV_REMOTE_AS_JOYSTICK :: "SDL_TV_REMOTE_AS_JOYSTICK";

SDL_HINT_VIDEO_ALLOW_SCREENSAVER :: "SDL_VIDEO_ALLOW_SCREENSAVER";

SDL_HINT_VIDEO_DOUBLE_BUFFER :: "SDL_VIDEO_DOUBLE_BUFFER";

SDL_HINT_VIDEO_EGL_ALLOW_TRANSPARENCY :: "SDL_VIDEO_EGL_ALLOW_TRANSPARENCY";

SDL_HINT_VIDEO_EXTERNAL_CONTEXT :: "SDL_VIDEO_EXTERNAL_CONTEXT";

SDL_HINT_VIDEO_HIGHDPI_DISABLED :: "SDL_VIDEO_HIGHDPI_DISABLED";

SDL_HINT_VIDEO_MAC_FULLSCREEN_SPACES :: "SDL_VIDEO_MAC_FULLSCREEN_SPACES";

SDL_HINT_VIDEO_MINIMIZE_ON_FOCUS_LOSS :: "SDL_VIDEO_MINIMIZE_ON_FOCUS_LOSS";

SDL_HINT_VIDEO_WAYLAND_ALLOW_LIBDECOR :: "SDL_VIDEO_WAYLAND_ALLOW_LIBDECOR";

SDL_HINT_VIDEO_WAYLAND_PREFER_LIBDECOR :: "SDL_VIDEO_WAYLAND_PREFER_LIBDECOR";

SDL_HINT_VIDEO_WAYLAND_MODE_EMULATION :: "SDL_VIDEO_WAYLAND_MODE_EMULATION";

SDL_HINT_VIDEO_WAYLAND_EMULATE_MOUSE_WARP :: "SDL_VIDEO_WAYLAND_EMULATE_MOUSE_WARP";

SDL_HINT_VIDEO_WINDOW_SHARE_PIXEL_FORMAT :: "SDL_VIDEO_WINDOW_SHARE_PIXEL_FORMAT";

SDL_HINT_VIDEO_FOREIGN_WINDOW_OPENGL :: "SDL_VIDEO_FOREIGN_WINDOW_OPENGL";

SDL_HINT_VIDEO_FOREIGN_WINDOW_VULKAN :: "SDL_VIDEO_FOREIGN_WINDOW_VULKAN";

SDL_HINT_VIDEO_WIN_D3DCOMPILER :: "SDL_VIDEO_WIN_D3DCOMPILER";

SDL_HINT_VIDEO_X11_FORCE_EGL :: "SDL_VIDEO_X11_FORCE_EGL";

SDL_HINT_VIDEO_X11_NET_WM_BYPASS_COMPOSITOR :: "SDL_VIDEO_X11_NET_WM_BYPASS_COMPOSITOR";

SDL_HINT_VIDEO_X11_NET_WM_PING :: "SDL_VIDEO_X11_NET_WM_PING";

SDL_HINT_VIDEO_X11_WINDOW_VISUALID :: "SDL_VIDEO_X11_WINDOW_VISUALID";

SDL_HINT_VIDEO_X11_XINERAMA :: "SDL_VIDEO_X11_XINERAMA";

SDL_HINT_VIDEO_X11_XRANDR :: "SDL_VIDEO_X11_XRANDR";

SDL_HINT_VIDEO_X11_XVIDMODE :: "SDL_VIDEO_X11_XVIDMODE";

SDL_HINT_WAVE_FACT_CHUNK :: "SDL_WAVE_FACT_CHUNK";

SDL_HINT_WAVE_RIFF_CHUNK_SIZE :: "SDL_WAVE_RIFF_CHUNK_SIZE";

SDL_HINT_WAVE_TRUNCATION :: "SDL_WAVE_TRUNCATION";

SDL_HINT_WINDOWS_DISABLE_THREAD_NAMING :: "SDL_WINDOWS_DISABLE_THREAD_NAMING";

SDL_HINT_WINDOWS_ENABLE_MENU_MNEMONICS :: "SDL_WINDOWS_ENABLE_MENU_MNEMONICS";

SDL_HINT_WINDOWS_ENABLE_MESSAGELOOP :: "SDL_WINDOWS_ENABLE_MESSAGELOOP";

SDL_HINT_WINDOWS_FORCE_MUTEX_CRITICAL_SECTIONS :: "SDL_WINDOWS_FORCE_MUTEX_CRITICAL_SECTIONS";

SDL_HINT_WINDOWS_FORCE_SEMAPHORE_KERNEL :: "SDL_WINDOWS_FORCE_SEMAPHORE_KERNEL";

SDL_HINT_WINDOWS_INTRESOURCE_ICON :: "SDL_WINDOWS_INTRESOURCE_ICON";

SDL_HINT_WINDOWS_INTRESOURCE_ICON_SMALL :: "SDL_WINDOWS_INTRESOURCE_ICON_SMALL";

SDL_HINT_WINDOWS_NO_CLOSE_ON_ALT_F4 :: "SDL_WINDOWS_NO_CLOSE_ON_ALT_F4";

SDL_HINT_WINDOWS_USE_D3D9EX :: "SDL_WINDOWS_USE_D3D9EX";

SDL_HINT_WINDOWS_DPI_AWARENESS :: "SDL_WINDOWS_DPI_AWARENESS";

SDL_HINT_WINDOWS_DPI_SCALING :: "SDL_WINDOWS_DPI_SCALING";

SDL_HINT_WINDOW_FRAME_USABLE_WHILE_CURSOR_HIDDEN :: "SDL_WINDOW_FRAME_USABLE_WHILE_CURSOR_HIDDEN";

SDL_HINT_WINDOW_NO_ACTIVATION_WHEN_SHOWN :: "SDL_WINDOW_NO_ACTIVATION_WHEN_SHOWN";

SDL_HINT_WINRT_HANDLE_BACK_BUTTON :: "SDL_WINRT_HANDLE_BACK_BUTTON";

SDL_HINT_WINRT_PRIVACY_POLICY_LABEL :: "SDL_WINRT_PRIVACY_POLICY_LABEL";

SDL_HINT_WINRT_PRIVACY_POLICY_URL :: "SDL_WINRT_PRIVACY_POLICY_URL";

SDL_HINT_X11_FORCE_OVERRIDE_REDIRECT :: "SDL_X11_FORCE_OVERRIDE_REDIRECT";

SDL_HINT_XINPUT_ENABLED :: "SDL_XINPUT_ENABLED";

SDL_HINT_DIRECTINPUT_ENABLED :: "SDL_DIRECTINPUT_ENABLED";

SDL_HINT_XINPUT_USE_OLD_JOYSTICK_MAPPING :: "SDL_XINPUT_USE_OLD_JOYSTICK_MAPPING";

SDL_HINT_AUDIO_INCLUDE_MONITORS :: "SDL_AUDIO_INCLUDE_MONITORS";

SDL_HINT_X11_WINDOW_TYPE :: "SDL_X11_WINDOW_TYPE";

SDL_HINT_QUIT_ON_LAST_WINDOW_CLOSE :: "SDL_QUIT_ON_LAST_WINDOW_CLOSE";

SDL_HINT_VIDEODRIVER :: "SDL_VIDEODRIVER";

SDL_HINT_AUDIODRIVER :: "SDL_AUDIODRIVER";

SDL_HINT_KMSDRM_DEVICE_INDEX :: "SDL_KMSDRM_DEVICE_INDEX";

SDL_HINT_TRACKPAD_IS_TOUCH_ONLY :: "SDL_TRACKPAD_IS_TOUCH_ONLY";

SDL_HINT_SHUTDOWN_DBUS_ON_QUIT :: "SDL_SHUTDOWN_DBUS_ON_QUIT";

SDL_HINT_APPLE_RWFROMFILE_USE_RESOURCES :: "SDL_APPLE_RWFROMFILE_USE_RESOURCES";

SDL_MAX_LOG_MESSAGE :: cast(s32) 4096;

SDL_NONSHAPEABLE_WINDOW :: cast(s32) -1;
SDL_INVALID_SHAPE_ARGUMENT :: cast(s32) -2;
SDL_WINDOW_LACKS_SHAPE :: cast(s32) -3;

SDL_MAJOR_VERSION :: cast(s32) 2;
SDL_MINOR_VERSION :: cast(s32) 32;
#if OS == .LINUX {
SDL_PATCHLEVEL :: cast(s32) 68;
} else {
SDL_PATCHLEVEL :: cast(s32) 10;
}

SDL_INIT_TIMER :: cast(u32) 0x1;
SDL_INIT_AUDIO :: cast(u32) 0x10;
SDL_INIT_VIDEO :: cast(u32) 0x20;
SDL_INIT_JOYSTICK :: cast(u32) 0x200;
SDL_INIT_HAPTIC :: cast(u32) 0x1000;
SDL_INIT_GAMECONTROLLER :: cast(u32) 0x2000;
SDL_INIT_EVENTS :: cast(u32) 0x4000;
SDL_INIT_SENSOR :: cast(u32) 0x8000;
SDL_INIT_NOPARACHUTE :: cast(u32) 0x100000;
SDL_INIT_EVERYTHING :: cast(u32) 0xf231;

#if OS == .LINUX {
XlibSpecificationRelease :: cast(s32) 6;

X_PROTOCOL :: cast(s32) 11;
X_PROTOCOL_REVISION :: cast(s32) 0;

None :: cast(s64) 0;

ParentRelative :: cast(s64) 1;

CopyFromParent :: cast(s64) 0;

PointerWindow :: cast(s64) 0;
InputFocus :: cast(s64) 1;

PointerRoot :: cast(s64) 1;

AnyPropertyType :: cast(s64) 0;

AnyKey :: cast(s64) 0;

AnyButton :: cast(s64) 0;

AllTemporary :: cast(s64) 0;

CurrentTime :: cast(s64) 0;

NoSymbol :: cast(s64) 0;

NoEventMask :: cast(s64) 0;
KeyPressMask :: cast(s64) 1;
KeyReleaseMask :: cast(s64) 2;
ButtonPressMask :: cast(s64) 4;
ButtonReleaseMask :: cast(s64) 8;
EnterWindowMask :: cast(s64) 16;
LeaveWindowMask :: cast(s64) 32;
PointerMotionMask :: cast(s64) 64;
PointerMotionHintMask :: cast(s64) 128;
Button1MotionMask :: cast(s64) 256;
Button2MotionMask :: cast(s64) 512;
Button3MotionMask :: cast(s64) 1024;
Button4MotionMask :: cast(s64) 2048;
Button5MotionMask :: cast(s64) 4096;
ButtonMotionMask :: cast(s64) 8192;
KeymapStateMask :: cast(s64) 16384;
ExposureMask :: cast(s64) 32768;
VisibilityChangeMask :: cast(s64) 65536;
StructureNotifyMask :: cast(s64) 131072;
ResizeRedirectMask :: cast(s64) 262144;
SubstructureNotifyMask :: cast(s64) 524288;
SubstructureRedirectMask :: cast(s64) 1048576;
FocusChangeMask :: cast(s64) 2097152;
PropertyChangeMask :: cast(s64) 4194304;
ColormapChangeMask :: cast(s64) 8388608;
OwnerGrabButtonMask :: cast(s64) 16777216;

KeyPress :: cast(s32) 2;
KeyRelease :: cast(s32) 3;
ButtonPress :: cast(s32) 4;
ButtonRelease :: cast(s32) 5;
MotionNotify :: cast(s32) 6;
EnterNotify :: cast(s32) 7;
LeaveNotify :: cast(s32) 8;
FocusIn :: cast(s32) 9;
FocusOut :: cast(s32) 10;
KeymapNotify :: cast(s32) 11;
Expose :: cast(s32) 12;
GraphicsExpose :: cast(s32) 13;
NoExpose :: cast(s32) 14;
VisibilityNotify :: cast(s32) 15;
CreateNotify :: cast(s32) 16;
DestroyNotify :: cast(s32) 17;
UnmapNotify :: cast(s32) 18;
MapNotify :: cast(s32) 19;
MapRequest :: cast(s32) 20;
ReparentNotify :: cast(s32) 21;
ConfigureNotify :: cast(s32) 22;
ConfigureRequest :: cast(s32) 23;
GravityNotify :: cast(s32) 24;
ResizeRequest :: cast(s32) 25;
CirculateNotify :: cast(s32) 26;
CirculateRequest :: cast(s32) 27;
PropertyNotify :: cast(s32) 28;
SelectionClear :: cast(s32) 29;
SelectionRequest :: cast(s32) 30;
SelectionNotify :: cast(s32) 31;
ColormapNotify :: cast(s32) 32;
ClientMessage :: cast(s32) 33;
MappingNotify :: cast(s32) 34;
GenericEvent :: cast(s32) 35;
LASTEvent :: cast(s32) 36;

ShiftMask :: cast(s32) 1;
LockMask :: cast(s32) 2;
ControlMask :: cast(s32) 4;
Mod1Mask :: cast(s32) 8;
Mod2Mask :: cast(s32) 16;
Mod3Mask :: cast(s32) 32;
Mod4Mask :: cast(s32) 64;
Mod5Mask :: cast(s32) 128;

ShiftMapIndex :: cast(s32) 0;
LockMapIndex :: cast(s32) 1;
ControlMapIndex :: cast(s32) 2;
Mod1MapIndex :: cast(s32) 3;
Mod2MapIndex :: cast(s32) 4;
Mod3MapIndex :: cast(s32) 5;
Mod4MapIndex :: cast(s32) 6;
Mod5MapIndex :: cast(s32) 7;

Button1Mask :: cast(s32) 256;
Button2Mask :: cast(s32) 512;
Button3Mask :: cast(s32) 1024;
Button4Mask :: cast(s32) 2048;
Button5Mask :: cast(s32) 4096;

AnyModifier :: cast(s32) 32768;

Button1 :: cast(s32) 1;
Button2 :: cast(s32) 2;
Button3 :: cast(s32) 3;
Button4 :: cast(s32) 4;
Button5 :: cast(s32) 5;

NotifyNormal :: cast(s32) 0;
NotifyGrab :: cast(s32) 1;
NotifyUngrab :: cast(s32) 2;
NotifyWhileGrabbed :: cast(s32) 3;

NotifyHint :: cast(s32) 1;

NotifyAncestor :: cast(s32) 0;
NotifyVirtual :: cast(s32) 1;
NotifyInferior :: cast(s32) 2;
NotifyNonlinear :: cast(s32) 3;
NotifyNonlinearVirtual :: cast(s32) 4;
NotifyPointer :: cast(s32) 5;
NotifyPointerRoot :: cast(s32) 6;
NotifyDetailNone :: cast(s32) 7;

VisibilityUnobscured :: cast(s32) 0;
VisibilityPartiallyObscured :: cast(s32) 1;
VisibilityFullyObscured :: cast(s32) 2;

PlaceOnTop :: cast(s32) 0;
PlaceOnBottom :: cast(s32) 1;

FamilyInternet :: cast(s32) 0;
FamilyDECnet :: cast(s32) 1;
FamilyChaos :: cast(s32) 2;
FamilyInternet6 :: cast(s32) 6;

FamilyServerInterpreted :: cast(s32) 5;

PropertyNewValue :: cast(s32) 0;
PropertyDelete :: cast(s32) 1;

ColormapUninstalled :: cast(s32) 0;
ColormapInstalled :: cast(s32) 1;

GrabModeSync :: cast(s32) 0;
GrabModeAsync :: cast(s32) 1;

GrabSuccess :: cast(s32) 0;
AlreadyGrabbed :: cast(s32) 1;
GrabInvalidTime :: cast(s32) 2;
GrabNotViewable :: cast(s32) 3;
GrabFrozen :: cast(s32) 4;

AsyncPointer :: cast(s32) 0;
SyncPointer :: cast(s32) 1;
ReplayPointer :: cast(s32) 2;
AsyncKeyboard :: cast(s32) 3;
SyncKeyboard :: cast(s32) 4;
ReplayKeyboard :: cast(s32) 5;
AsyncBoth :: cast(s32) 6;
SyncBoth :: cast(s32) 7;

RevertToNone :: cast(s32) 0;
RevertToPointerRoot :: cast(s32) 1;
RevertToParent :: cast(s32) 2;

Success :: cast(s32) 0;
BadRequest :: cast(s32) 1;
BadValue :: cast(s32) 2;
BadWindow :: cast(s32) 3;
BadPixmap :: cast(s32) 4;
BadAtom :: cast(s32) 5;
BadCursor :: cast(s32) 6;
BadFont :: cast(s32) 7;
BadMatch :: cast(s32) 8;
BadDrawable :: cast(s32) 9;
BadAccess :: cast(s32) 10;

BadAlloc :: cast(s32) 11;
BadColor :: cast(s32) 12;
BadGC :: cast(s32) 13;
BadIDChoice :: cast(s32) 14;
BadName :: cast(s32) 15;
BadLength :: cast(s32) 16;
BadImplementation :: cast(s32) 17;

FirstExtensionError :: cast(s32) 128;
LastExtensionError :: cast(s32) 255;

InputOutput :: cast(s32) 1;
InputOnly :: cast(s32) 2;

CWBackPixmap :: cast(s64) 1;
CWBackPixel :: cast(s64) 2;
CWBorderPixmap :: cast(s64) 4;
CWBorderPixel :: cast(s64) 8;
CWBitGravity :: cast(s64) 16;
CWWinGravity :: cast(s64) 32;
CWBackingStore :: cast(s64) 64;
CWBackingPlanes :: cast(s64) 128;
CWBackingPixel :: cast(s64) 256;
CWOverrideRedirect :: cast(s64) 512;
CWSaveUnder :: cast(s64) 1024;
CWEventMask :: cast(s64) 2048;
CWDontPropagate :: cast(s64) 4096;
CWColormap :: cast(s64) 8192;
CWCursor :: cast(s64) 16384;

CWX :: cast(s32) 1;
CWY :: cast(s32) 2;
CWWidth :: cast(s32) 4;
CWHeight :: cast(s32) 8;
CWBorderWidth :: cast(s32) 16;
CWSibling :: cast(s32) 32;
CWStackMode :: cast(s32) 64;

ForgetGravity :: cast(s32) 0;
NorthWestGravity :: cast(s32) 1;
NorthGravity :: cast(s32) 2;
NorthEastGravity :: cast(s32) 3;
WestGravity :: cast(s32) 4;
CenterGravity :: cast(s32) 5;
EastGravity :: cast(s32) 6;
SouthWestGravity :: cast(s32) 7;
SouthGravity :: cast(s32) 8;
SouthEastGravity :: cast(s32) 9;
StaticGravity :: cast(s32) 10;

UnmapGravity :: cast(s32) 0;

NotUseful :: cast(s32) 0;
WhenMapped :: cast(s32) 1;
Always :: cast(s32) 2;

IsUnmapped :: cast(s32) 0;
IsUnviewable :: cast(s32) 1;
IsViewable :: cast(s32) 2;

SetModeInsert :: cast(s32) 0;
SetModeDelete :: cast(s32) 1;

DestroyAll :: cast(s32) 0;
RetainPermanent :: cast(s32) 1;
RetainTemporary :: cast(s32) 2;

Above :: cast(s32) 0;
Below :: cast(s32) 1;
TopIf :: cast(s32) 2;
BottomIf :: cast(s32) 3;
Opposite :: cast(s32) 4;

RaiseLowest :: cast(s32) 0;
LowerHighest :: cast(s32) 1;

PropModeReplace :: cast(s32) 0;
PropModePrepend :: cast(s32) 1;
PropModeAppend :: cast(s32) 2;

GXclear :: cast(s32) 0;
GXand :: cast(s32) 1;
GXandReverse :: cast(s32) 2;
GXcopy :: cast(s32) 3;
GXandInverted :: cast(s32) 4;
GXnoop :: cast(s32) 5;
GXxor :: cast(s32) 6;
GXor :: cast(s32) 7;
GXnor :: cast(s32) 8;
GXequiv :: cast(s32) 9;
GXinvert :: cast(s32) 10;
GXorReverse :: cast(s32) 11;
GXcopyInverted :: cast(s32) 12;
GXorInverted :: cast(s32) 13;
GXnand :: cast(s32) 14;
GXset :: cast(s32) 15;

LineSolid :: cast(s32) 0;
LineOnOffDash :: cast(s32) 1;
LineDoubleDash :: cast(s32) 2;

CapNotLast :: cast(s32) 0;
CapButt :: cast(s32) 1;
CapRound :: cast(s32) 2;
CapProjecting :: cast(s32) 3;

JoinMiter :: cast(s32) 0;
JoinRound :: cast(s32) 1;
JoinBevel :: cast(s32) 2;

FillSolid :: cast(s32) 0;
FillTiled :: cast(s32) 1;
FillStippled :: cast(s32) 2;
FillOpaqueStippled :: cast(s32) 3;

EvenOddRule :: cast(s32) 0;
WindingRule :: cast(s32) 1;

ClipByChildren :: cast(s32) 0;
IncludeInferiors :: cast(s32) 1;

Unsorted :: cast(s32) 0;
YSorted :: cast(s32) 1;
YXSorted :: cast(s32) 2;
YXBanded :: cast(s32) 3;

CoordModeOrigin :: cast(s32) 0;
CoordModePrevious :: cast(s32) 1;

Complex :: cast(s32) 0;
Nonconvex :: cast(s32) 1;
Convex :: cast(s32) 2;

ArcChord :: cast(s32) 0;
ArcPieSlice :: cast(s32) 1;

GCFunction :: cast(s64) 1;
GCPlaneMask :: cast(s64) 2;
GCForeground :: cast(s64) 4;
GCBackground :: cast(s64) 8;
GCLineWidth :: cast(s64) 16;
GCLineStyle :: cast(s64) 32;
GCCapStyle :: cast(s64) 64;
GCJoinStyle :: cast(s64) 128;
GCFillStyle :: cast(s64) 256;
GCFillRule :: cast(s64) 512;
GCTile :: cast(s64) 1024;
GCStipple :: cast(s64) 2048;
GCTileStipXOrigin :: cast(s64) 4096;
GCTileStipYOrigin :: cast(s64) 8192;
GCFont :: cast(s64) 16384;
GCSubwindowMode :: cast(s64) 32768;
GCGraphicsExposures :: cast(s64) 65536;
GCClipXOrigin :: cast(s64) 131072;
GCClipYOrigin :: cast(s64) 262144;
GCClipMask :: cast(s64) 524288;
GCDashOffset :: cast(s64) 1048576;
GCDashList :: cast(s64) 2097152;
GCArcMode :: cast(s64) 4194304;

GCLastBit :: cast(s32) 22;

FontLeftToRight :: cast(s32) 0;
FontRightToLeft :: cast(s32) 1;

FontChange :: cast(s32) 255;

XYBitmap :: cast(s32) 0;
XYPixmap :: cast(s32) 1;
ZPixmap :: cast(s32) 2;

AllocNone :: cast(s32) 0;
AllocAll :: cast(s32) 1;

DoRed :: cast(s32) 1;
DoGreen :: cast(s32) 2;
DoBlue :: cast(s32) 4;

CursorShape :: cast(s32) 0;
TileShape :: cast(s32) 1;
StippleShape :: cast(s32) 2;

AutoRepeatModeOff :: cast(s32) 0;
AutoRepeatModeOn :: cast(s32) 1;
AutoRepeatModeDefault :: cast(s32) 2;

LedModeOff :: cast(s32) 0;
LedModeOn :: cast(s32) 1;

KBKeyClickPercent :: cast(s64) 1;
KBBellPercent :: cast(s64) 2;
KBBellPitch :: cast(s64) 4;
KBBellDuration :: cast(s64) 8;
KBLed :: cast(s64) 16;
KBLedMode :: cast(s64) 32;
KBKey :: cast(s64) 64;
KBAutoRepeatMode :: cast(s64) 128;

MappingSuccess :: cast(s32) 0;
MappingBusy :: cast(s32) 1;
MappingFailed :: cast(s32) 2;

MappingModifier :: cast(s32) 0;
MappingKeyboard :: cast(s32) 1;
MappingPointer :: cast(s32) 2;

DontPreferBlanking :: cast(s32) 0;
PreferBlanking :: cast(s32) 1;
DefaultBlanking :: cast(s32) 2;

DisableScreenSaver :: cast(s32) 0;
DisableScreenInterval :: cast(s32) 0;

DontAllowExposures :: cast(s32) 0;
AllowExposures :: cast(s32) 1;
DefaultExposures :: cast(s32) 2;

ScreenSaverReset :: cast(s32) 0;
ScreenSaverActive :: cast(s32) 1;

HostInsert :: cast(s32) 0;
HostDelete :: cast(s32) 1;

EnableAccess :: cast(s32) 1;
DisableAccess :: cast(s32) 0;

StaticGray :: cast(s32) 0;
GrayScale :: cast(s32) 1;
StaticColor :: cast(s32) 2;
PseudoColor :: cast(s32) 3;
TrueColor :: cast(s32) 4;
DirectColor :: cast(s32) 5;

LSBFirst :: cast(s32) 0;
MSBFirst :: cast(s32) 1;

NeedFunctionPrototypes :: cast(s32) 1;

NeedVarargsPrototypes :: cast(s32) 1;

NeedNestedPrototypes :: cast(s32) 1;

FUNCPROTO :: cast(s32) 15;

NeedWidePrototypes :: cast(s32) 0;

X_HAVE_UTF8_STRING :: cast(s32) 1;

True :: cast(s32) 1;
False :: cast(s32) 0;

QueuedAlready :: cast(s32) 0;
QueuedAfterReading :: cast(s32) 1;
QueuedAfterFlush :: cast(s32) 2;

AllPlanes :: cast(u64) 0xffffffffffffffff;

XNRequiredCharSet :: "requiredCharSet";
XNQueryOrientation :: "queryOrientation";
XNBaseFontName :: "baseFontName";
XNOMAutomatic :: "omAutomatic";
XNMissingCharSet :: "missingCharSet";
XNDefaultString :: "defaultString";
XNOrientation :: "orientation";
XNDirectionalDependentDrawing :: "directionalDependentDrawing";
XNContextualDrawing :: "contextualDrawing";
XNFontInfo :: "fontInfo";

XIMPreeditArea :: cast(s64) 1;
XIMPreeditCallbacks :: cast(s64) 2;
XIMPreeditPosition :: cast(s64) 4;
XIMPreeditNothing :: cast(s64) 8;
XIMPreeditNone :: cast(s64) 16;
XIMStatusArea :: cast(s64) 256;
XIMStatusCallbacks :: cast(s64) 512;
XIMStatusNothing :: cast(s64) 1024;
XIMStatusNone :: cast(s64) 2048;

XNVaNestedList :: "XNVaNestedList";
XNQueryInputStyle :: "queryInputStyle";
XNClientWindow :: "clientWindow";
XNInputStyle :: "inputStyle";
XNFocusWindow :: "focusWindow";
XNResourceName :: "resourceName";
XNResourceClass :: "resourceClass";
XNGeometryCallback :: "geometryCallback";
XNDestroyCallback :: "destroyCallback";
XNFilterEvents :: "filterEvents";
XNPreeditStartCallback :: "preeditStartCallback";
XNPreeditDoneCallback :: "preeditDoneCallback";
XNPreeditDrawCallback :: "preeditDrawCallback";
XNPreeditCaretCallback :: "preeditCaretCallback";
XNPreeditStateNotifyCallback :: "preeditStateNotifyCallback";
XNPreeditAttributes :: "preeditAttributes";
XNStatusStartCallback :: "statusStartCallback";
XNStatusDoneCallback :: "statusDoneCallback";
XNStatusDrawCallback :: "statusDrawCallback";
XNStatusAttributes :: "statusAttributes";
XNArea :: "area";
XNAreaNeeded :: "areaNeeded";
XNSpotLocation :: "spotLocation";
XNColormap :: "colorMap";
XNStdColormap :: "stdColorMap";
XNForeground :: "foreground";
XNBackground :: "background";
XNBackgroundPixmap :: "backgroundPixmap";
XNFontSet :: "fontSet";
XNLineSpace :: "lineSpace";
XNCursor :: "cursor";

XNQueryIMValuesList :: "queryIMValuesList";
XNQueryICValuesList :: "queryICValuesList";
XNVisiblePosition :: "visiblePosition";
XNR6PreeditCallback :: "r6PreeditCallback";
XNStringConversionCallback :: "stringConversionCallback";
XNStringConversion :: "stringConversion";
XNResetState :: "resetState";
XNHotKey :: "hotKey";
XNHotKeyState :: "hotKeyState";
XNPreeditState :: "preeditState";
XNSeparatorofNestedList :: "separatorofNestedList";

XBufferOverflow :: cast(s32) -1;
XLookupNone :: cast(s32) 1;
XLookupChars :: cast(s32) 2;
XLookupKeySym :: cast(s32) 3;
XLookupBoth :: cast(s32) 4;

XIMReverse :: cast(s64) 1;
XIMUnderline :: cast(s64) 2;
XIMHighlight :: cast(s64) 4;
XIMPrimary :: cast(s64) 32;
XIMSecondary :: cast(s64) 64;
XIMTertiary :: cast(s64) 128;
XIMVisibleToForward :: cast(s64) 256;
XIMVisibleToBackword :: cast(s64) 512;
XIMVisibleToCenter :: cast(s64) 1024;

XIMPreeditUnKnown :: cast(s64) 0;
XIMPreeditEnable :: cast(s64) 1;
XIMPreeditDisable :: cast(s64) 2;

XIMInitialState :: cast(s64) 1;
XIMPreserveState :: cast(s64) 2;

XIMStringConversionLeftEdge :: cast(s32) 1;
XIMStringConversionRightEdge :: cast(s32) 2;
XIMStringConversionTopEdge :: cast(s32) 4;
XIMStringConversionBottomEdge :: cast(s32) 8;
XIMStringConversionConcealed :: cast(s32) 16;
XIMStringConversionWrapped :: cast(s32) 32;

XIMStringConversionBuffer :: cast(s32) 1;
XIMStringConversionLine :: cast(s32) 2;
XIMStringConversionWord :: cast(s32) 3;
XIMStringConversionChar :: cast(s32) 4;

XIMStringConversionSubstitution :: cast(s32) 1;
XIMStringConversionRetrieval :: cast(s32) 2;

XIMHotKeyStateON :: cast(s64) 1;
XIMHotKeyStateOFF :: cast(s64) 2;

XATOM_H :: cast(s32) 1;

XA_PRIMARY :: cast(Atom) 0x1;
XA_SECONDARY :: cast(Atom) 0x2;
XA_ARC :: cast(Atom) 0x3;
XA_ATOM :: cast(Atom) 0x4;
XA_BITMAP :: cast(Atom) 0x5;
XA_CARDINAL :: cast(Atom) 0x6;
XA_COLORMAP :: cast(Atom) 0x7;
XA_CURSOR :: cast(Atom) 0x8;
XA_CUT_BUFFER0 :: cast(Atom) 0x9;
XA_CUT_BUFFER1 :: cast(Atom) 0xa;
XA_CUT_BUFFER2 :: cast(Atom) 0xb;
XA_CUT_BUFFER3 :: cast(Atom) 0xc;
XA_CUT_BUFFER4 :: cast(Atom) 0xd;
XA_CUT_BUFFER5 :: cast(Atom) 0xe;
XA_CUT_BUFFER6 :: cast(Atom) 0xf;
XA_CUT_BUFFER7 :: cast(Atom) 0x10;
XA_DRAWABLE :: cast(Atom) 0x11;
XA_FONT :: cast(Atom) 0x12;
XA_INTEGER :: cast(Atom) 0x13;
XA_PIXMAP :: cast(Atom) 0x14;
XA_POINT :: cast(Atom) 0x15;
XA_RECTANGLE :: cast(Atom) 0x16;
XA_RESOURCE_MANAGER :: cast(Atom) 0x17;
XA_RGB_COLOR_MAP :: cast(Atom) 0x18;
XA_RGB_BEST_MAP :: cast(Atom) 0x19;
XA_RGB_BLUE_MAP :: cast(Atom) 0x1a;
XA_RGB_DEFAULT_MAP :: cast(Atom) 0x1b;
XA_RGB_GRAY_MAP :: cast(Atom) 0x1c;
XA_RGB_GREEN_MAP :: cast(Atom) 0x1d;
XA_RGB_RED_MAP :: cast(Atom) 0x1e;
XA_STRING :: cast(Atom) 0x1f;
XA_VISUALID :: cast(Atom) 0x20;
XA_WINDOW :: cast(Atom) 0x21;
XA_WM_COMMAND :: cast(Atom) 0x22;
XA_WM_HINTS :: cast(Atom) 0x23;
XA_WM_CLIENT_MACHINE :: cast(Atom) 0x24;
XA_WM_ICON_NAME :: cast(Atom) 0x25;
XA_WM_ICON_SIZE :: cast(Atom) 0x26;
XA_WM_NAME :: cast(Atom) 0x27;
XA_WM_NORMAL_HINTS :: cast(Atom) 0x28;
XA_WM_SIZE_HINTS :: cast(Atom) 0x29;
XA_WM_ZOOM_HINTS :: cast(Atom) 0x2a;
XA_MIN_SPACE :: cast(Atom) 0x2b;
XA_NORM_SPACE :: cast(Atom) 0x2c;
XA_MAX_SPACE :: cast(Atom) 0x2d;
XA_END_SPACE :: cast(Atom) 0x2e;
XA_SUPERSCRIPT_X :: cast(Atom) 0x2f;
XA_SUPERSCRIPT_Y :: cast(Atom) 0x30;
XA_SUBSCRIPT_X :: cast(Atom) 0x31;
XA_SUBSCRIPT_Y :: cast(Atom) 0x32;
XA_UNDERLINE_POSITION :: cast(Atom) 0x33;
XA_UNDERLINE_THICKNESS :: cast(Atom) 0x34;
XA_STRIKEOUT_ASCENT :: cast(Atom) 0x35;
XA_STRIKEOUT_DESCENT :: cast(Atom) 0x36;
XA_ITALIC_ANGLE :: cast(Atom) 0x37;
XA_X_HEIGHT :: cast(Atom) 0x38;
XA_QUAD_WIDTH :: cast(Atom) 0x39;
XA_WEIGHT :: cast(Atom) 0x3a;
XA_POINT_SIZE :: cast(Atom) 0x3b;
XA_RESOLUTION :: cast(Atom) 0x3c;
XA_COPYRIGHT :: cast(Atom) 0x3d;
XA_NOTICE :: cast(Atom) 0x3e;
XA_FONT_NAME :: cast(Atom) 0x3f;
XA_FAMILY_NAME :: cast(Atom) 0x40;
XA_FULL_NAME :: cast(Atom) 0x41;
XA_CAP_HEIGHT :: cast(Atom) 0x42;
XA_WM_CLASS :: cast(Atom) 0x43;
XA_WM_TRANSIENT_FOR :: cast(Atom) 0x44;

XA_LAST_PREDEFINED :: cast(Atom) 0x44;
}

SDL_METALVIEW_TAG :: cast(s32) 255;

#if OS != .WINDOWS && CPU == .X64 {
C_Va_List_Cursor :: struct {
    gp_offset:         u32 #align 4;
    fp_offset:         u32 #align 4;
    overflow_arg_area: *void #align 8;
    reg_save_area:     *void #align 8;
}

C_Va_List_Arg :: *C_Va_List_Cursor;
} else {
C_Va_List_Arg :: *u8;
}

SDL_GetPlatform :: () -> *s8 #foreign libSDL2;

SDL_bool :: enum u32 {
    FALSE :: 0;
    TRUE  :: 1;

    SDL_FALSE :: FALSE;
    SDL_TRUE  :: TRUE;
}

Sint8 :: s8;

Uint8 :: u8;

Sint16 :: s16;

Uint16 :: u16;

Sint32 :: s32;

Uint32 :: u32;

Sint64 :: s64;

Uint64 :: u64;

SDL_DUMMY_ENUM :: enum u32 {
    DUMMY_ENUM_VALUE :: 0;
}

SDL_malloc :: (size: u64) -> *void #foreign libSDL2;
SDL_calloc :: (nmemb: u64, size: u64) -> *void #foreign libSDL2;
SDL_realloc :: (mem: *void, size: u64) -> *void #foreign libSDL2;
SDL_free :: (mem: *void) #foreign libSDL2;

SDL_malloc_func :: #type (size: u64) -> *void #c_call;
SDL_calloc_func :: #type (nmemb: u64, size: u64) -> *void #c_call;
SDL_realloc_func :: #type (mem: *void, size: u64) -> *void #c_call;
SDL_free_func :: #type (mem: *void) -> void #c_call;

SDL_GetOriginalMemoryFunctions :: (malloc_func: *SDL_malloc_func, calloc_func: *SDL_calloc_func, realloc_func: *SDL_realloc_func, free_func: *SDL_free_func) #foreign libSDL2;

SDL_GetMemoryFunctions :: (malloc_func: *SDL_malloc_func, calloc_func: *SDL_calloc_func, realloc_func: *SDL_realloc_func, free_func: *SDL_free_func) #foreign libSDL2;

SDL_SetMemoryFunctions :: (malloc_func: SDL_malloc_func, calloc_func: SDL_calloc_func, realloc_func: SDL_realloc_func, free_func: SDL_free_func) -> s32 #foreign libSDL2;

SDL_GetNumAllocations :: () -> s32 #foreign libSDL2;

SDL_getenv :: (name: *s8) -> *s8 #foreign libSDL2;
SDL_setenv :: (name: *s8, value: *s8, overwrite: s32) -> s32 #foreign libSDL2;

SDL_CompareCallback :: #type (unknown0: *void, unknown1: *void) -> s32 #c_call;
SDL_qsort :: (base: *void, nmemb: u64, size: u64, compare: SDL_CompareCallback) #foreign libSDL2;
SDL_bsearch :: (key: *void, base: *void, nmemb: u64, size: u64, compare: SDL_CompareCallback) -> *void #foreign libSDL2;

SDL_abs :: (x: s32) -> s32 #foreign libSDL2;

SDL_isalpha :: (x: s32) -> s32 #foreign libSDL2;
SDL_isalnum :: (x: s32) -> s32 #foreign libSDL2;
SDL_isblank :: (x: s32) -> s32 #foreign libSDL2;
SDL_iscntrl :: (x: s32) -> s32 #foreign libSDL2;
SDL_isdigit :: (x: s32) -> s32 #foreign libSDL2;
SDL_isxdigit :: (x: s32) -> s32 #foreign libSDL2;
SDL_ispunct :: (x: s32) -> s32 #foreign libSDL2;
SDL_isspace :: (x: s32) -> s32 #foreign libSDL2;
SDL_isupper :: (x: s32) -> s32 #foreign libSDL2;
SDL_islower :: (x: s32) -> s32 #foreign libSDL2;
SDL_isprint :: (x: s32) -> s32 #foreign libSDL2;
SDL_isgraph :: (x: s32) -> s32 #foreign libSDL2;
SDL_toupper :: (x: s32) -> s32 #foreign libSDL2;
SDL_tolower :: (x: s32) -> s32 #foreign libSDL2;

SDL_crc16 :: (crc: Uint16, data: *void, len: u64) -> Uint16 #foreign libSDL2;
SDL_crc32 :: (crc: Uint32, data: *void, len: u64) -> Uint32 #foreign libSDL2;

SDL_memset :: (dst: *void, c: s32, len: u64) -> *void #foreign libSDL2;

SDL_memcpy :: (dst: *void, src: *void, len: u64) -> *void #foreign libSDL2;

SDL_memmove :: (dst: *void, src: *void, len: u64) -> *void #foreign libSDL2;
SDL_memcmp :: (s1: *void, s2: *void, len: u64) -> s32 #foreign libSDL2;

SDL_wcslen :: (wstr: *SDL_WChar) -> u64 #foreign libSDL2;
SDL_wcslcpy :: (dst: *SDL_WChar, src: *SDL_WChar, maxlen: u64) -> u64 #foreign libSDL2;
SDL_wcslcat :: (dst: *SDL_WChar, src: *SDL_WChar, maxlen: u64) -> u64 #foreign libSDL2;
SDL_wcsdup :: (wstr: *SDL_WChar) -> *SDL_WChar #foreign libSDL2;
SDL_wcsstr :: (haystack: *SDL_WChar, needle: *SDL_WChar) -> *SDL_WChar #foreign libSDL2;

SDL_wcscmp :: (str1: *SDL_WChar, str2: *SDL_WChar) -> s32 #foreign libSDL2;
SDL_wcsncmp :: (str1: *SDL_WChar, str2: *SDL_WChar, maxlen: u64) -> s32 #foreign libSDL2;
SDL_wcscasecmp :: (str1: *SDL_WChar, str2: *SDL_WChar) -> s32 #foreign libSDL2;
SDL_wcsncasecmp :: (str1: *SDL_WChar, str2: *SDL_WChar, len: u64) -> s32 #foreign libSDL2;

SDL_strlen :: (str: *s8) -> u64 #foreign libSDL2;
SDL_strlcpy :: (dst: *s8, src: *s8, maxlen: u64) -> u64 #foreign libSDL2;
SDL_utf8strlcpy :: (dst: *s8, src: *s8, dst_bytes: u64) -> u64 #foreign libSDL2;
SDL_strlcat :: (dst: *s8, src: *s8, maxlen: u64) -> u64 #foreign libSDL2;
SDL_strdup :: (str: *s8) -> *s8 #foreign libSDL2;
SDL_strrev :: (str: *s8) -> *s8 #foreign libSDL2;
SDL_strupr :: (str: *s8) -> *s8 #foreign libSDL2;
SDL_strlwr :: (str: *s8) -> *s8 #foreign libSDL2;
SDL_strchr :: (str: *s8, c: s32) -> *s8 #foreign libSDL2;
SDL_strrchr :: (str: *s8, c: s32) -> *s8 #foreign libSDL2;
SDL_strstr :: (haystack: *s8, needle: *s8) -> *s8 #foreign libSDL2;
SDL_strcasestr :: (haystack: *s8, needle: *s8) -> *s8 #foreign libSDL2;
SDL_strtokr :: (s1: *s8, s2: *s8, saveptr: **s8) -> *s8 #foreign libSDL2;
SDL_utf8strlen :: (str: *s8) -> u64 #foreign libSDL2;
SDL_utf8strnlen :: (str: *s8, bytes: u64) -> u64 #foreign libSDL2;

SDL_itoa :: (value: s32, str: *s8, radix: s32) -> *s8 #foreign libSDL2;
SDL_uitoa :: (value: u32, str: *s8, radix: s32) -> *s8 #foreign libSDL2;
SDL_ltoa :: (value: SDL_Long, str: *s8, radix: s32) -> *s8 #foreign libSDL2;
SDL_ultoa :: (value: SDL_ULong, str: *s8, radix: s32) -> *s8 #foreign libSDL2;
SDL_lltoa :: (value: Sint64, str: *s8, radix: s32) -> *s8 #foreign libSDL2;
SDL_ulltoa :: (value: Uint64, str: *s8, radix: s32) -> *s8 #foreign libSDL2;

SDL_atoi :: (str: *s8) -> s32 #foreign libSDL2;
SDL_atof :: (str: *s8) -> float64 #foreign libSDL2;
SDL_strtol :: (str: *s8, endp: **s8, base: s32) -> SDL_Long #foreign libSDL2;
SDL_strtoul :: (str: *s8, endp: **s8, base: s32) -> SDL_ULong #foreign libSDL2;
SDL_strtoll :: (str: *s8, endp: **s8, base: s32) -> Sint64 #foreign libSDL2;
SDL_strtoull :: (str: *s8, endp: **s8, base: s32) -> Uint64 #foreign libSDL2;
SDL_strtod :: (str: *s8, endp: **s8) -> float64 #foreign libSDL2;

SDL_strcmp :: (str1: *s8, str2: *s8) -> s32 #foreign libSDL2;
SDL_strncmp :: (str1: *s8, str2: *s8, maxlen: u64) -> s32 #foreign libSDL2;
SDL_strcasecmp :: (str1: *s8, str2: *s8) -> s32 #foreign libSDL2;
SDL_strncasecmp :: (str1: *s8, str2: *s8, len: u64) -> s32 #foreign libSDL2;

SDL_sscanf :: (text: *s8, fmt: *s8, __args: ..Any) -> s32 #foreign libSDL2;
SDL_vsscanf :: (text: *s8, fmt: *s8, ap: C_Va_List_Arg) -> s32 #foreign libSDL2;
SDL_snprintf :: (text: *s8, maxlen: u64, fmt: *s8, __args: ..Any) -> s32 #foreign libSDL2;
SDL_vsnprintf :: (text: *s8, maxlen: u64, fmt: *s8, ap: C_Va_List_Arg) -> s32 #foreign libSDL2;
SDL_asprintf :: (strp: **s8, fmt: *s8, __args: ..Any) -> s32 #foreign libSDL2;
SDL_vasprintf :: (strp: **s8, fmt: *s8, ap: C_Va_List_Arg) -> s32 #foreign libSDL2;

SDL_acos :: (x: float64) -> float64 #foreign libSDL2;
SDL_acosf :: (x: float32) -> float32 #foreign libSDL2;
SDL_asin :: (x: float64) -> float64 #foreign libSDL2;
SDL_asinf :: (x: float32) -> float32 #foreign libSDL2;
SDL_atan :: (x: float64) -> float64 #foreign libSDL2;
SDL_atanf :: (x: float32) -> float32 #foreign libSDL2;
SDL_atan2 :: (y: float64, x: float64) -> float64 #foreign libSDL2;
SDL_atan2f :: (y: float32, x: float32) -> float32 #foreign libSDL2;
SDL_ceil :: (x: float64) -> float64 #foreign libSDL2;
SDL_ceilf :: (x: float32) -> float32 #foreign libSDL2;
SDL_copysign :: (x: float64, y: float64) -> float64 #foreign libSDL2;
SDL_copysignf :: (x: float32, y: float32) -> float32 #foreign libSDL2;
SDL_cos :: (x: float64) -> float64 #foreign libSDL2;
SDL_cosf :: (x: float32) -> float32 #foreign libSDL2;
SDL_exp :: (x: float64) -> float64 #foreign libSDL2;
SDL_expf :: (x: float32) -> float32 #foreign libSDL2;
SDL_fabs :: (x: float64) -> float64 #foreign libSDL2;
SDL_fabsf :: (x: float32) -> float32 #foreign libSDL2;
SDL_floor :: (x: float64) -> float64 #foreign libSDL2;
SDL_floorf :: (x: float32) -> float32 #foreign libSDL2;
SDL_trunc :: (x: float64) -> float64 #foreign libSDL2;
SDL_truncf :: (x: float32) -> float32 #foreign libSDL2;
SDL_fmod :: (x: float64, y: float64) -> float64 #foreign libSDL2;
SDL_fmodf :: (x: float32, y: float32) -> float32 #foreign libSDL2;
SDL_log :: (x: float64) -> float64 #foreign libSDL2;
SDL_logf :: (x: float32) -> float32 #foreign libSDL2;
SDL_log10 :: (x: float64) -> float64 #foreign libSDL2;
SDL_log10f :: (x: float32) -> float32 #foreign libSDL2;
SDL_pow :: (x: float64, y: float64) -> float64 #foreign libSDL2;
SDL_powf :: (x: float32, y: float32) -> float32 #foreign libSDL2;
SDL_round :: (x: float64) -> float64 #foreign libSDL2;
SDL_roundf :: (x: float32) -> float32 #foreign libSDL2;
SDL_lround :: (x: float64) -> SDL_Long #foreign libSDL2;
SDL_lroundf :: (x: float32) -> SDL_Long #foreign libSDL2;
SDL_scalbn :: (x: float64, n: s32) -> float64 #foreign libSDL2;
SDL_scalbnf :: (x: float32, n: s32) -> float32 #foreign libSDL2;
SDL_sin :: (x: float64) -> float64 #foreign libSDL2;
SDL_sinf :: (x: float32) -> float32 #foreign libSDL2;
SDL_sqrt :: (x: float64) -> float64 #foreign libSDL2;
SDL_sqrtf :: (x: float32) -> float32 #foreign libSDL2;
SDL_tan :: (x: float64) -> float64 #foreign libSDL2;
SDL_tanf :: (x: float32) -> float32 #foreign libSDL2;

_SDL_iconv_t :: struct {}
SDL_iconv_t :: *_SDL_iconv_t;
SDL_iconv_open :: (tocode: *s8, fromcode: *s8) -> SDL_iconv_t #foreign libSDL2;
SDL_iconv_close :: (cd: SDL_iconv_t) -> s32 #foreign libSDL2;
SDL_iconv :: (cd: SDL_iconv_t, inbuf: **s8, inbytesleft: *u64, outbuf: **s8, outbytesleft: *u64) -> u64 #foreign libSDL2;

SDL_iconv_string :: (tocode: *s8, fromcode: *s8, inbuf: *s8, inbytesleft: u64) -> *s8 #foreign libSDL2;

SDL_main_func :: #type (argc: s32, argv: **s8) -> s32 #c_call;

SDL_SetMainReady :: () #foreign libSDL2;

SDL_AssertState :: enum u32 {
    RETRY         :: 0;
    BREAK         :: 1;
    ABORT         :: 2;
    IGNORE        :: 3;
    ALWAYS_IGNORE :: 4;

    SDL_ASSERTION_RETRY         :: RETRY;
    SDL_ASSERTION_BREAK         :: BREAK;
    SDL_ASSERTION_ABORT         :: ABORT;
    SDL_ASSERTION_IGNORE        :: IGNORE;
    SDL_ASSERTION_ALWAYS_IGNORE :: ALWAYS_IGNORE;
}

SDL_AssertData :: struct {
    always_ignore: s32 #align 4;
    trigger_count: u32 #align 4;
    condition:     *s8 #align 8;
    filename:      *s8 #align 8;
    linenum:       s32 #align 4;
    function:      *s8 #align 8;
    next:          *SDL_AssertData #align 8;
}

SDL_ReportAssertion :: (unk0: *SDL_AssertData, unk1: *s8, unk2: *s8, unk3: s32) -> SDL_AssertState #foreign libSDL2;

SDL_AssertionHandler :: #type (data: *SDL_AssertData, userdata: *void) -> SDL_AssertState #c_call;

SDL_SetAssertionHandler :: (handler: SDL_AssertionHandler, userdata: *void) #foreign libSDL2;

SDL_GetDefaultAssertionHandler :: () -> SDL_AssertionHandler #foreign libSDL2;

SDL_GetAssertionHandler :: (puserdata: **void) -> SDL_AssertionHandler #foreign libSDL2;

SDL_GetAssertionReport :: () -> *SDL_AssertData #foreign libSDL2;

SDL_ResetAssertionReport :: () #foreign libSDL2;

SDL_SpinLock :: s32;

SDL_AtomicTryLock :: (lock: *SDL_SpinLock) -> SDL_bool #foreign libSDL2;

SDL_AtomicLock :: (lock: *SDL_SpinLock) #foreign libSDL2;

SDL_AtomicUnlock :: (lock: *SDL_SpinLock) #foreign libSDL2;

SDL_MemoryBarrierReleaseFunction :: () #foreign libSDL2;
SDL_MemoryBarrierAcquireFunction :: () #foreign libSDL2;

SDL_atomic_t :: struct {
    value: s32 #align 4;
}

SDL_AtomicCAS :: (a: *SDL_atomic_t, oldval: s32, newval: s32) -> SDL_bool #foreign libSDL2;

SDL_AtomicSet :: (a: *SDL_atomic_t, v: s32) -> s32 #foreign libSDL2;

SDL_AtomicGet :: (a: *SDL_atomic_t) -> s32 #foreign libSDL2;

SDL_AtomicAdd :: (a: *SDL_atomic_t, v: s32) -> s32 #foreign libSDL2;

SDL_AtomicCASPtr :: (a: **void, oldval: *void, newval: *void) -> SDL_bool #foreign libSDL2;

SDL_AtomicSetPtr :: (a: **void, v: *void) -> *void #foreign libSDL2;

SDL_AtomicGetPtr :: (a: **void) -> *void #foreign libSDL2;

SDL_SetError :: (fmt: *s8, __args: ..Any) -> s32 #foreign libSDL2;

SDL_GetError :: () -> *u8 #foreign libSDL2;

SDL_GetErrorMsg :: (errstr: *s8, maxlen: s32) -> *s8 #foreign libSDL2;

SDL_ClearError :: () #foreign libSDL2;

SDL_errorcode :: enum u32 {
    ENOMEM      :: 0;
    EFREAD      :: 1;
    EFWRITE     :: 2;
    EFSEEK      :: 3;
    UNSUPPORTED :: 4;
    LASTERROR   :: 5;

    SDL_ENOMEM      :: ENOMEM;
    SDL_EFREAD      :: EFREAD;
    SDL_EFWRITE     :: EFWRITE;
    SDL_EFSEEK      :: EFSEEK;
    SDL_UNSUPPORTED :: UNSUPPORTED;
    SDL_LASTERROR   :: LASTERROR;
}

SDL_Error :: (code: SDL_errorcode) -> s32 #foreign libSDL2;

SDL_mutex :: struct {}

SDL_CreateMutex :: () -> *SDL_mutex #foreign libSDL2;

SDL_LockMutex :: (mutex: *SDL_mutex) -> s32 #foreign libSDL2;

SDL_TryLockMutex :: (mutex: *SDL_mutex) -> s32 #foreign libSDL2;

SDL_UnlockMutex :: (mutex: *SDL_mutex) -> s32 #foreign libSDL2;

SDL_DestroyMutex :: (mutex: *SDL_mutex) #foreign libSDL2;

SDL_semaphore :: struct {}
SDL_sem :: SDL_semaphore;

SDL_CreateSemaphore :: (initial_value: Uint32) -> *SDL_sem #foreign libSDL2;

SDL_DestroySemaphore :: (sem: *SDL_sem) #foreign libSDL2;

SDL_SemWait :: (sem: *SDL_sem) -> s32 #foreign libSDL2;

SDL_SemTryWait :: (sem: *SDL_sem) -> s32 #foreign libSDL2;

SDL_SemWaitTimeout :: (sem: *SDL_sem, timeout: Uint32) -> s32 #foreign libSDL2;

SDL_SemPost :: (sem: *SDL_sem) -> s32 #foreign libSDL2;

SDL_SemValue :: (sem: *SDL_sem) -> Uint32 #foreign libSDL2;

SDL_cond :: struct {}

SDL_CreateCond :: () -> *SDL_cond #foreign libSDL2;

SDL_DestroyCond :: (cond: *SDL_cond) #foreign libSDL2;

SDL_CondSignal :: (cond: *SDL_cond) -> s32 #foreign libSDL2;

SDL_CondBroadcast :: (cond: *SDL_cond) -> s32 #foreign libSDL2;

SDL_CondWait :: (cond: *SDL_cond, mutex: *SDL_mutex) -> s32 #foreign libSDL2;

SDL_CondWaitTimeout :: (cond: *SDL_cond, mutex: *SDL_mutex, ms: Uint32) -> s32 #foreign libSDL2;

SDL_Thread :: struct {}

SDL_threadID :: SDL_ULong;

SDL_TLSID :: u32;

SDL_ThreadPriority :: enum u32 {
    LOW           :: 0;
    NORMAL        :: 1;
    HIGH          :: 2;
    TIME_CRITICAL :: 3;

    SDL_THREAD_PRIORITY_LOW           :: LOW;
    SDL_THREAD_PRIORITY_NORMAL        :: NORMAL;
    SDL_THREAD_PRIORITY_HIGH          :: HIGH;
    SDL_THREAD_PRIORITY_TIME_CRITICAL :: TIME_CRITICAL;
}

SDL_ThreadFunction :: #type (data: *void) -> s32 #c_call;

#if OS != .WINDOWS {
SDL_CreateThread :: (fn: SDL_ThreadFunction, name: *s8, data: *void) -> *SDL_Thread #foreign libSDL2;

SDL_CreateThreadWithStackSize :: (fn: SDL_ThreadFunction, name: *s8, stacksize: u64, data: *void) -> *SDL_Thread #foreign libSDL2;
}

SDL_GetThreadName :: (thread: *SDL_Thread) -> *s8 #foreign libSDL2;

SDL_ThreadID :: () -> SDL_threadID #foreign libSDL2;

SDL_GetThreadID :: (thread: *SDL_Thread) -> SDL_threadID #foreign libSDL2;

SDL_SetThreadPriority :: (priority: SDL_ThreadPriority) -> s32 #foreign libSDL2;

SDL_WaitThread :: (thread: *SDL_Thread, status: *s32) #foreign libSDL2;

SDL_DetachThread :: (thread: *SDL_Thread) #foreign libSDL2;

SDL_TLSCreate :: () -> SDL_TLSID #foreign libSDL2;

SDL_TLSGet :: (id: SDL_TLSID) -> *void #foreign libSDL2;

SDL_TLSDestructorCallback :: #type (unknown0: *void) -> void #c_call;

SDL_TLSSet :: (id: SDL_TLSID, value: *void, destructor: SDL_TLSDestructorCallback) -> s32 #foreign libSDL2;

SDL_TLSCleanup :: () #foreign libSDL2;

SDL_RWops :: struct {
    size:   #type (context: *SDL_RWops) -> Sint64 #c_call #align 8;

    seek:   #type (context: *SDL_RWops, offset: Sint64, whence: s32) -> Sint64 #c_call #align 8;

    read:   #type (context: *SDL_RWops, ptr: *void, size: u64, maxnum: u64) -> u64 #c_call #align 8;

    write:  #type (context: *SDL_RWops, ptr: *void, size: u64, num: u64) -> u64 #c_call #align 8;

    close:  #type (context: *SDL_RWops) -> s32 #c_call #align 8;

    type:   Uint32 #align 4;
    hidden: union {
        #if OS == .WINDOWS {
            windowsio: SDL_WindowsIO;
        }
        stdio:   struct {
            autoclose: SDL_bool #align 4;
            fp:        *void #align 8;
        };

        mem:     struct {
            base: *Uint8 #align 8;
            here: *Uint8 #align 8;
            stop: *Uint8 #align 8;
        };
        unknown: struct {
            data1: *void #align 8;
            data2: *void #align 8;
        };
    };
}

SDL_RWFromFile :: (file: *s8, mode: *s8) -> *SDL_RWops #foreign libSDL2;

SDL_RWFromFP :: (fp: *void, autoclose: SDL_bool) -> *SDL_RWops #foreign libSDL2;

SDL_RWFromMem :: (mem: *void, size: s32) -> *SDL_RWops #foreign libSDL2;

SDL_RWFromConstMem :: (mem: *void, size: s32) -> *SDL_RWops #foreign libSDL2;

SDL_AllocRW :: () -> *SDL_RWops #foreign libSDL2;

SDL_FreeRW :: (area: *SDL_RWops) #foreign libSDL2;

SDL_RWsize :: (_context: *SDL_RWops) -> Sint64 #foreign libSDL2;

SDL_RWseek :: (_context: *SDL_RWops, offset: Sint64, whence: s32) -> Sint64 #foreign libSDL2;

SDL_RWtell :: (_context: *SDL_RWops) -> Sint64 #foreign libSDL2;

SDL_RWread :: (_context: *SDL_RWops, ptr: *void, size: u64, maxnum: u64) -> u64 #foreign libSDL2;

SDL_RWwrite :: (_context: *SDL_RWops, ptr: *void, size: u64, num: u64) -> u64 #foreign libSDL2;

SDL_RWclose :: (_context: *SDL_RWops) -> s32 #foreign libSDL2;

SDL_LoadFile_RW :: (src: *SDL_RWops, datasize: *u64, freesrc: s32) -> *void #foreign libSDL2;

SDL_LoadFile :: (file: *s8, datasize: *u64) -> *void #foreign libSDL2;

SDL_ReadU8 :: (src: *SDL_RWops) -> Uint8 #foreign libSDL2;

SDL_ReadLE16 :: (src: *SDL_RWops) -> Uint16 #foreign libSDL2;

SDL_ReadBE16 :: (src: *SDL_RWops) -> Uint16 #foreign libSDL2;

SDL_ReadLE32 :: (src: *SDL_RWops) -> Uint32 #foreign libSDL2;

SDL_ReadBE32 :: (src: *SDL_RWops) -> Uint32 #foreign libSDL2;

SDL_ReadLE64 :: (src: *SDL_RWops) -> Uint64 #foreign libSDL2;

SDL_ReadBE64 :: (src: *SDL_RWops) -> Uint64 #foreign libSDL2;

SDL_WriteU8 :: (dst: *SDL_RWops, value: Uint8) -> u64 #foreign libSDL2;

SDL_WriteLE16 :: (dst: *SDL_RWops, value: Uint16) -> u64 #foreign libSDL2;

SDL_WriteBE16 :: (dst: *SDL_RWops, value: Uint16) -> u64 #foreign libSDL2;

SDL_WriteLE32 :: (dst: *SDL_RWops, value: Uint32) -> u64 #foreign libSDL2;

SDL_WriteBE32 :: (dst: *SDL_RWops, value: Uint32) -> u64 #foreign libSDL2;

SDL_WriteLE64 :: (dst: *SDL_RWops, value: Uint64) -> u64 #foreign libSDL2;

SDL_WriteBE64 :: (dst: *SDL_RWops, value: Uint64) -> u64 #foreign libSDL2;

SDL_AudioFormat :: Uint16;

SDL_AudioCallback :: #type (userdata: *void, stream: *Uint8, len: s32) -> void #c_call;

SDL_AudioSpec :: struct {
    freq:     s32 #align 4;
    format:   SDL_AudioFormat #align 2;
    channels: Uint8;
    silence:  Uint8;
    samples:  Uint16 #align 2;
    padding:  Uint16 #align 2;
    size:     Uint32 #align 4;
    callback: SDL_AudioCallback #align 8;
    userdata: *void #align 8;
}

SDL_AudioFilter :: #type (cvt: *SDL_AudioCVT, format: SDL_AudioFormat) -> void #c_call;

SDL_AudioCVT :: Packed_AudioCVT;

SDL_GetNumAudioDrivers :: () -> s32 #foreign libSDL2;

SDL_GetAudioDriver :: (index: s32) -> *s8 #foreign libSDL2;

SDL_AudioInit :: (driver_name: *s8) -> s32 #foreign libSDL2;

SDL_AudioQuit :: () #foreign libSDL2;

SDL_GetCurrentAudioDriver :: () -> *s8 #foreign libSDL2;

SDL_OpenAudio :: (desired: *SDL_AudioSpec, obtained: *SDL_AudioSpec) -> s32 #foreign libSDL2;

SDL_AudioDeviceID :: Uint32;

SDL_GetNumAudioDevices :: (iscapture: s32) -> s32 #foreign libSDL2;

SDL_GetAudioDeviceName :: (index: s32, iscapture: s32) -> *s8 #foreign libSDL2;

SDL_GetAudioDeviceSpec :: (index: s32, iscapture: s32, spec: *SDL_AudioSpec) -> s32 #foreign libSDL2;

SDL_GetDefaultAudioInfo :: (name: **s8, spec: *SDL_AudioSpec, iscapture: s32) -> s32 #foreign libSDL2;

SDL_OpenAudioDevice :: (device: *s8, iscapture: s32, desired: *SDL_AudioSpec, obtained: *SDL_AudioSpec, allowed_changes: s32) -> SDL_AudioDeviceID #foreign libSDL2;

SDL_AudioStatus :: enum u32 {
    STOPPED :: 0;
    PLAYING :: 1;
    PAUSED  :: 2;

    SDL_AUDIO_STOPPED :: STOPPED;
    SDL_AUDIO_PLAYING :: PLAYING;
    SDL_AUDIO_PAUSED  :: PAUSED;
}

SDL_GetAudioStatus :: () -> SDL_AudioStatus #foreign libSDL2;

SDL_GetAudioDeviceStatus :: (dev: SDL_AudioDeviceID) -> SDL_AudioStatus #foreign libSDL2;

SDL_PauseAudio :: (pause_on: s32) #foreign libSDL2;

SDL_PauseAudioDevice :: (dev: SDL_AudioDeviceID, pause_on: s32) #foreign libSDL2;

SDL_LoadWAV_RW :: (src: *SDL_RWops, freesrc: s32, spec: *SDL_AudioSpec, audio_buf: **Uint8, audio_len: *Uint32) -> *SDL_AudioSpec #foreign libSDL2;

SDL_FreeWAV :: (audio_buf: *Uint8) #foreign libSDL2;

SDL_BuildAudioCVT :: (cvt: *SDL_AudioCVT, src_format: SDL_AudioFormat, src_channels: Uint8, src_rate: s32, dst_format: SDL_AudioFormat, dst_channels: Uint8, dst_rate: s32) -> s32 #foreign libSDL2;

SDL_ConvertAudio :: (cvt: *SDL_AudioCVT) -> s32 #foreign libSDL2;

_SDL_AudioStream :: struct {}
SDL_AudioStream :: _SDL_AudioStream;

SDL_NewAudioStream :: (src_format: SDL_AudioFormat, src_channels: Uint8, src_rate: s32, dst_format: SDL_AudioFormat, dst_channels: Uint8, dst_rate: s32) -> *SDL_AudioStream #foreign libSDL2;

SDL_AudioStreamPut :: (stream: *SDL_AudioStream, buf: *void, len: s32) -> s32 #foreign libSDL2;

SDL_AudioStreamGet :: (stream: *SDL_AudioStream, buf: *void, len: s32) -> s32 #foreign libSDL2;

SDL_AudioStreamAvailable :: (stream: *SDL_AudioStream) -> s32 #foreign libSDL2;

SDL_AudioStreamFlush :: (stream: *SDL_AudioStream) -> s32 #foreign libSDL2;

SDL_AudioStreamClear :: (stream: *SDL_AudioStream) #foreign libSDL2;

SDL_FreeAudioStream :: (stream: *SDL_AudioStream) #foreign libSDL2;

SDL_MixAudio :: (dst: *Uint8, src: *Uint8, len: Uint32, volume: s32) #foreign libSDL2;

SDL_MixAudioFormat :: (dst: *Uint8, src: *Uint8, format: SDL_AudioFormat, len: Uint32, volume: s32) #foreign libSDL2;

SDL_QueueAudio :: (dev: SDL_AudioDeviceID, data: *void, len: Uint32) -> s32 #foreign libSDL2;

SDL_DequeueAudio :: (dev: SDL_AudioDeviceID, data: *void, len: Uint32) -> Uint32 #foreign libSDL2;

SDL_GetQueuedAudioSize :: (dev: SDL_AudioDeviceID) -> Uint32 #foreign libSDL2;

SDL_ClearQueuedAudio :: (dev: SDL_AudioDeviceID) #foreign libSDL2;

SDL_LockAudio :: () #foreign libSDL2;

SDL_LockAudioDevice :: (dev: SDL_AudioDeviceID) #foreign libSDL2;

SDL_UnlockAudio :: () #foreign libSDL2;

SDL_UnlockAudioDevice :: (dev: SDL_AudioDeviceID) #foreign libSDL2;

SDL_CloseAudio :: () #foreign libSDL2;

SDL_CloseAudioDevice :: (dev: SDL_AudioDeviceID) #foreign libSDL2;

SDL_SetClipboardText :: (text: *s8) -> s32 #foreign libSDL2;

SDL_GetClipboardText :: () -> *s8 #foreign libSDL2;

SDL_HasClipboardText :: () -> SDL_bool #foreign libSDL2;

SDL_SetPrimarySelectionText :: (text: *s8) -> s32 #foreign libSDL2;

SDL_GetPrimarySelectionText :: () -> *s8 #foreign libSDL2;

SDL_HasPrimarySelectionText :: () -> SDL_bool #foreign libSDL2;

SDL_GetCPUCount :: () -> s32 #foreign libSDL2;

SDL_GetCPUCacheLineSize :: () -> s32 #foreign libSDL2;

SDL_HasRDTSC :: () -> SDL_bool #foreign libSDL2;

SDL_HasAltiVec :: () -> SDL_bool #foreign libSDL2;

SDL_HasMMX :: () -> SDL_bool #foreign libSDL2;

SDL_Has3DNow :: () -> SDL_bool #foreign libSDL2;

SDL_HasSSE :: () -> SDL_bool #foreign libSDL2;

SDL_HasSSE2 :: () -> SDL_bool #foreign libSDL2;

SDL_HasSSE3 :: () -> SDL_bool #foreign libSDL2;

SDL_HasSSE41 :: () -> SDL_bool #foreign libSDL2;

SDL_HasSSE42 :: () -> SDL_bool #foreign libSDL2;

SDL_HasAVX :: () -> SDL_bool #foreign libSDL2;

SDL_HasAVX2 :: () -> SDL_bool #foreign libSDL2;

SDL_HasAVX512F :: () -> SDL_bool #foreign libSDL2;

SDL_HasARMSIMD :: () -> SDL_bool #foreign libSDL2;

SDL_HasNEON :: () -> SDL_bool #foreign libSDL2;

SDL_HasLSX :: () -> SDL_bool #foreign libSDL2;

SDL_HasLASX :: () -> SDL_bool #foreign libSDL2;

SDL_GetSystemRAM :: () -> s32 #foreign libSDL2;

SDL_SIMDGetAlignment :: () -> u64 #foreign libSDL2;

SDL_SIMDAlloc :: (len: u64) -> *void #foreign libSDL2;

SDL_SIMDRealloc :: (mem: *void, len: u64) -> *void #foreign libSDL2;

SDL_SIMDFree :: (ptr: *void) #foreign libSDL2;

SDL_PixelType :: enum u32 {
    UNKNOWN  :: 0;
    INDEX1   :: 1;
    INDEX4   :: 2;
    INDEX8   :: 3;
    PACKED8  :: 4;
    PACKED16 :: 5;
    PACKED32 :: 6;
    ARRAYU8  :: 7;
    ARRAYU16 :: 8;
    ARRAYU32 :: 9;
    ARRAYF16 :: 10;
    ARRAYF32 :: 11;

    INDEX2   :: 12;

    SDL_PIXELTYPE_UNKNOWN  :: UNKNOWN;
    SDL_PIXELTYPE_INDEX1   :: INDEX1;
    SDL_PIXELTYPE_INDEX4   :: INDEX4;
    SDL_PIXELTYPE_INDEX8   :: INDEX8;
    SDL_PIXELTYPE_PACKED8  :: PACKED8;
    SDL_PIXELTYPE_PACKED16 :: PACKED16;
    SDL_PIXELTYPE_PACKED32 :: PACKED32;
    SDL_PIXELTYPE_ARRAYU8  :: ARRAYU8;
    SDL_PIXELTYPE_ARRAYU16 :: ARRAYU16;
    SDL_PIXELTYPE_ARRAYU32 :: ARRAYU32;
    SDL_PIXELTYPE_ARRAYF16 :: ARRAYF16;
    SDL_PIXELTYPE_ARRAYF32 :: ARRAYF32;

    SDL_PIXELTYPE_INDEX2   :: INDEX2;
}

SDL_BitmapOrder :: enum u32 {
    NONE  :: 0;
    _4321 :: 1;
    _1234 :: 2;

    SDL_BITMAPORDER_NONE :: NONE;
    SDL_BITMAPORDER_4321 :: _4321;
    SDL_BITMAPORDER_1234 :: _1234;
}

SDL_PackedOrder :: enum u32 {
    NONE :: 0;
    XRGB :: 1;
    RGBX :: 2;
    ARGB :: 3;
    RGBA :: 4;
    XBGR :: 5;
    BGRX :: 6;
    ABGR :: 7;
    BGRA :: 8;

    SDL_PACKEDORDER_NONE :: NONE;
    SDL_PACKEDORDER_XRGB :: XRGB;
    SDL_PACKEDORDER_RGBX :: RGBX;
    SDL_PACKEDORDER_ARGB :: ARGB;
    SDL_PACKEDORDER_RGBA :: RGBA;
    SDL_PACKEDORDER_XBGR :: XBGR;
    SDL_PACKEDORDER_BGRX :: BGRX;
    SDL_PACKEDORDER_ABGR :: ABGR;
    SDL_PACKEDORDER_BGRA :: BGRA;
}

SDL_ArrayOrder :: enum u32 {
    NONE :: 0;
    RGB  :: 1;
    RGBA :: 2;
    ARGB :: 3;
    BGR  :: 4;
    BGRA :: 5;
    ABGR :: 6;

    SDL_ARRAYORDER_NONE :: NONE;
    SDL_ARRAYORDER_RGB  :: RGB;
    SDL_ARRAYORDER_RGBA :: RGBA;
    SDL_ARRAYORDER_ARGB :: ARGB;
    SDL_ARRAYORDER_BGR  :: BGR;
    SDL_ARRAYORDER_BGRA :: BGRA;
    SDL_ARRAYORDER_ABGR :: ABGR;
}

SDL_PackedLayout :: enum u32 {
    NONE     :: 0;
    _332     :: 1;
    _4444    :: 2;
    _1555    :: 3;
    _5551    :: 4;
    _565     :: 5;
    _8888    :: 6;
    _2101010 :: 7;
    _1010102 :: 8;

    SDL_PACKEDLAYOUT_NONE    :: NONE;
    SDL_PACKEDLAYOUT_332     :: _332;
    SDL_PACKEDLAYOUT_4444    :: _4444;
    SDL_PACKEDLAYOUT_1555    :: _1555;
    SDL_PACKEDLAYOUT_5551    :: _5551;
    SDL_PACKEDLAYOUT_565     :: _565;
    SDL_PACKEDLAYOUT_8888    :: _8888;
    SDL_PACKEDLAYOUT_2101010 :: _2101010;
    SDL_PACKEDLAYOUT_1010102 :: _1010102;
}

SDL_PixelFormatEnum :: enum u32 {
    UNKNOWN      :: 0;
    INDEX1LSB    :: 286261504;
    INDEX1MSB    :: 287310080;
    INDEX2LSB    :: 470811136;
    INDEX2MSB    :: 471859712;
    INDEX4LSB    :: 303039488;
    INDEX4MSB    :: 304088064;
    INDEX8       :: 318769153;
    RGB332       :: 336660481;
    XRGB4444     :: 353504258;
    RGB444       :: 353504258;
    XBGR4444     :: 357698562;
    BGR444       :: 357698562;
    XRGB1555     :: 353570562;
    RGB555       :: 353570562;
    XBGR1555     :: 357764866;
    BGR555       :: 357764866;
    ARGB4444     :: 355602434;
    RGBA4444     :: 356651010;
    ABGR4444     :: 359796738;
    BGRA4444     :: 360845314;
    ARGB1555     :: 355667970;
    RGBA5551     :: 356782082;
    ABGR1555     :: 359862274;
    BGRA5551     :: 360976386;
    RGB565       :: 353701890;
    BGR565       :: 357896194;
    RGB24        :: 386930691;
    BGR24        :: 390076419;
    XRGB8888     :: 370546692;
    RGB888       :: 370546692;
    RGBX8888     :: 371595268;
    XBGR8888     :: 374740996;
    BGR888       :: 374740996;
    BGRX8888     :: 375789572;
    ARGB8888     :: 372645892;
    RGBA8888     :: 373694468;
    ABGR8888     :: 376840196;
    BGRA8888     :: 377888772;
    ARGB2101010  :: 372711428;

    RGBA32       :: 376840196;
    ARGB32       :: 377888772;
    BGRA32       :: 372645892;
    ABGR32       :: 373694468;
    RGBX32       :: 374740996;
    XRGB32       :: 375789572;
    BGRX32       :: 370546692;
    XBGR32       :: 371595268;

    YV12         :: 842094169;
    IYUV         :: 1448433993;
    YUY2         :: 844715353;
    UYVY         :: 1498831189;
    YVYU         :: 1431918169;
    NV12         :: 842094158;
    NV21         :: 825382478;
    EXTERNAL_OES :: 542328143;

    SDL_PIXELFORMAT_UNKNOWN      :: UNKNOWN;
    SDL_PIXELFORMAT_INDEX1LSB    :: INDEX1LSB;
    SDL_PIXELFORMAT_INDEX1MSB    :: INDEX1MSB;
    SDL_PIXELFORMAT_INDEX2LSB    :: INDEX2LSB;
    SDL_PIXELFORMAT_INDEX2MSB    :: INDEX2MSB;
    SDL_PIXELFORMAT_INDEX4LSB    :: INDEX4LSB;
    SDL_PIXELFORMAT_INDEX4MSB    :: INDEX4MSB;
    SDL_PIXELFORMAT_INDEX8       :: INDEX8;
    SDL_PIXELFORMAT_RGB332       :: RGB332;
    SDL_PIXELFORMAT_XRGB4444     :: XRGB4444;
    SDL_PIXELFORMAT_RGB444       :: RGB444;
    SDL_PIXELFORMAT_XBGR4444     :: XBGR4444;
    SDL_PIXELFORMAT_BGR444       :: BGR444;
    SDL_PIXELFORMAT_XRGB1555     :: XRGB1555;
    SDL_PIXELFORMAT_RGB555       :: RGB555;
    SDL_PIXELFORMAT_XBGR1555     :: XBGR1555;
    SDL_PIXELFORMAT_BGR555       :: BGR555;
    SDL_PIXELFORMAT_ARGB4444     :: ARGB4444;
    SDL_PIXELFORMAT_RGBA4444     :: RGBA4444;
    SDL_PIXELFORMAT_ABGR4444     :: ABGR4444;
    SDL_PIXELFORMAT_BGRA4444     :: BGRA4444;
    SDL_PIXELFORMAT_ARGB1555     :: ARGB1555;
    SDL_PIXELFORMAT_RGBA5551     :: RGBA5551;
    SDL_PIXELFORMAT_ABGR1555     :: ABGR1555;
    SDL_PIXELFORMAT_BGRA5551     :: BGRA5551;
    SDL_PIXELFORMAT_RGB565       :: RGB565;
    SDL_PIXELFORMAT_BGR565       :: BGR565;
    SDL_PIXELFORMAT_RGB24        :: RGB24;
    SDL_PIXELFORMAT_BGR24        :: BGR24;
    SDL_PIXELFORMAT_XRGB8888     :: XRGB8888;
    SDL_PIXELFORMAT_RGB888       :: RGB888;
    SDL_PIXELFORMAT_RGBX8888     :: RGBX8888;
    SDL_PIXELFORMAT_XBGR8888     :: XBGR8888;
    SDL_PIXELFORMAT_BGR888       :: BGR888;
    SDL_PIXELFORMAT_BGRX8888     :: BGRX8888;
    SDL_PIXELFORMAT_ARGB8888     :: ARGB8888;
    SDL_PIXELFORMAT_RGBA8888     :: RGBA8888;
    SDL_PIXELFORMAT_ABGR8888     :: ABGR8888;
    SDL_PIXELFORMAT_BGRA8888     :: BGRA8888;
    SDL_PIXELFORMAT_ARGB2101010  :: ARGB2101010;

    SDL_PIXELFORMAT_RGBA32       :: RGBA32;
    SDL_PIXELFORMAT_ARGB32       :: ARGB32;
    SDL_PIXELFORMAT_BGRA32       :: BGRA32;
    SDL_PIXELFORMAT_ABGR32       :: ABGR32;
    SDL_PIXELFORMAT_RGBX32       :: RGBX32;
    SDL_PIXELFORMAT_XRGB32       :: XRGB32;
    SDL_PIXELFORMAT_BGRX32       :: BGRX32;
    SDL_PIXELFORMAT_XBGR32       :: XBGR32;

    SDL_PIXELFORMAT_YV12         :: YV12;
    SDL_PIXELFORMAT_IYUV         :: IYUV;
    SDL_PIXELFORMAT_YUY2         :: YUY2;
    SDL_PIXELFORMAT_UYVY         :: UYVY;
    SDL_PIXELFORMAT_YVYU         :: YVYU;
    SDL_PIXELFORMAT_NV12         :: NV12;
    SDL_PIXELFORMAT_NV21         :: NV21;
    SDL_PIXELFORMAT_EXTERNAL_OES :: EXTERNAL_OES;
}

SDL_Color :: struct {
    r: Uint8;
    g: Uint8;
    b: Uint8;
    a: Uint8;
}

SDL_Palette :: struct {
    ncolors:  s32 #align 4;
    colors:   *SDL_Color #align 8;
    version:  Uint32 #align 4;
    refcount: s32 #align 4;
}

SDL_PixelFormat :: struct {
    format:        Uint32 #align 4;
    palette:       *SDL_Palette #align 8;
    BitsPerPixel:  Uint8;
    BytesPerPixel: Uint8;
    padding:       [2] Uint8;
    Rmask:         Uint32 #align 4;
    Gmask:         Uint32 #align 4;
    Bmask:         Uint32 #align 4;
    Amask:         Uint32 #align 4;
    Rloss:         Uint8;
    Gloss:         Uint8;
    Bloss:         Uint8;
    Aloss:         Uint8;
    Rshift:        Uint8;
    Gshift:        Uint8;
    Bshift:        Uint8;
    Ashift:        Uint8;
    refcount:      s32 #align 4;
    next:          *SDL_PixelFormat #align 8;
}

SDL_GetPixelFormatName :: (format: Uint32) -> *s8 #foreign libSDL2;

SDL_PixelFormatEnumToMasks :: (format: Uint32, bpp: *s32, Rmask: *Uint32, Gmask: *Uint32, Bmask: *Uint32, Amask: *Uint32) -> SDL_bool #foreign libSDL2;

SDL_MasksToPixelFormatEnum :: (bpp: s32, Rmask: Uint32, Gmask: Uint32, Bmask: Uint32, Amask: Uint32) -> Uint32 #foreign libSDL2;

SDL_AllocFormat :: (pixel_format: Uint32) -> *SDL_PixelFormat #foreign libSDL2;

SDL_FreeFormat :: (format: *SDL_PixelFormat) #foreign libSDL2;

SDL_AllocPalette :: (ncolors: s32) -> *SDL_Palette #foreign libSDL2;

SDL_SetPixelFormatPalette :: (format: *SDL_PixelFormat, palette: *SDL_Palette) -> s32 #foreign libSDL2;

SDL_SetPaletteColors :: (palette: *SDL_Palette, colors: *SDL_Color, firstcolor: s32, ncolors: s32) -> s32 #foreign libSDL2;

SDL_FreePalette :: (palette: *SDL_Palette) #foreign libSDL2;

SDL_MapRGB :: (format: *SDL_PixelFormat, r: Uint8, g: Uint8, b: Uint8) -> Uint32 #foreign libSDL2;

SDL_MapRGBA :: (format: *SDL_PixelFormat, r: Uint8, g: Uint8, b: Uint8, a: Uint8) -> Uint32 #foreign libSDL2;

SDL_GetRGB :: (pixel: Uint32, format: *SDL_PixelFormat, r: *Uint8, g: *Uint8, b: *Uint8) #foreign libSDL2;

SDL_GetRGBA :: (pixel: Uint32, format: *SDL_PixelFormat, r: *Uint8, g: *Uint8, b: *Uint8, a: *Uint8) #foreign libSDL2;

SDL_CalculateGammaRamp :: (gamma: float32, ramp: *Uint16) #foreign libSDL2;

SDL_Point :: struct {
    x: s32 #align 4;
    y: s32 #align 4;
}

SDL_FPoint :: struct {
    x: float32 #align 4;
    y: float32 #align 4;
}

SDL_Rect :: struct {
    x: s32 #align 4;
    y: s32 #align 4;
    w: s32 #align 4;
    h: s32 #align 4;
}

SDL_FRect :: struct {
    x: float32 #align 4;
    y: float32 #align 4;
    w: float32 #align 4;
    h: float32 #align 4;
}

SDL_HasIntersection :: (A: *SDL_Rect, B: *SDL_Rect) -> SDL_bool #foreign libSDL2;

SDL_IntersectRect :: (A: *SDL_Rect, B: *SDL_Rect, result: *SDL_Rect) -> SDL_bool #foreign libSDL2;

SDL_UnionRect :: (A: *SDL_Rect, B: *SDL_Rect, result: *SDL_Rect) #foreign libSDL2;

SDL_EnclosePoints :: (points: *SDL_Point, count: s32, clip: *SDL_Rect, result: *SDL_Rect) -> SDL_bool #foreign libSDL2;

SDL_IntersectRectAndLine :: (rect: *SDL_Rect, X1: *s32, Y1: *s32, X2: *s32, Y2: *s32) -> SDL_bool #foreign libSDL2;

SDL_HasIntersectionF :: (A: *SDL_FRect, B: *SDL_FRect) -> SDL_bool #foreign libSDL2;

SDL_IntersectFRect :: (A: *SDL_FRect, B: *SDL_FRect, result: *SDL_FRect) -> SDL_bool #foreign libSDL2;

SDL_UnionFRect :: (A: *SDL_FRect, B: *SDL_FRect, result: *SDL_FRect) #foreign libSDL2;

SDL_EncloseFPoints :: (points: *SDL_FPoint, count: s32, clip: *SDL_FRect, result: *SDL_FRect) -> SDL_bool #foreign libSDL2;

SDL_IntersectFRectAndLine :: (rect: *SDL_FRect, X1: *float32, Y1: *float32, X2: *float32, Y2: *float32) -> SDL_bool #foreign libSDL2;

SDL_BlendMode :: enum u32 {
    NONE    :: 0;

    BLEND   :: 1;

    ADD     :: 2;

    MOD     :: 4;

    MUL     :: 8;

    INVALID :: 2147483647;

    SDL_BLENDMODE_NONE    :: NONE;

    SDL_BLENDMODE_BLEND   :: BLEND;

    SDL_BLENDMODE_ADD     :: ADD;

    SDL_BLENDMODE_MOD     :: MOD;

    SDL_BLENDMODE_MUL     :: MUL;

    SDL_BLENDMODE_INVALID :: INVALID;
}

SDL_BlendOperation :: enum u32 {
    ADD          :: 1;
    SUBTRACT     :: 2;
    REV_SUBTRACT :: 3;
    MINIMUM      :: 4;
    MAXIMUM      :: 5;

    SDL_BLENDOPERATION_ADD          :: ADD;
    SDL_BLENDOPERATION_SUBTRACT     :: SUBTRACT;
    SDL_BLENDOPERATION_REV_SUBTRACT :: REV_SUBTRACT;
    SDL_BLENDOPERATION_MINIMUM      :: MINIMUM;
    SDL_BLENDOPERATION_MAXIMUM      :: MAXIMUM;
}

SDL_BlendFactor :: enum u32 {
    ZERO                :: 1;
    ONE                 :: 2;
    SRC_COLOR           :: 3;
    ONE_MINUS_SRC_COLOR :: 4;
    SRC_ALPHA           :: 5;
    ONE_MINUS_SRC_ALPHA :: 6;
    DST_COLOR           :: 7;
    ONE_MINUS_DST_COLOR :: 8;
    DST_ALPHA           :: 9;
    ONE_MINUS_DST_ALPHA :: 10;

    SDL_BLENDFACTOR_ZERO                :: ZERO;
    SDL_BLENDFACTOR_ONE                 :: ONE;
    SDL_BLENDFACTOR_SRC_COLOR           :: SRC_COLOR;
    SDL_BLENDFACTOR_ONE_MINUS_SRC_COLOR :: ONE_MINUS_SRC_COLOR;
    SDL_BLENDFACTOR_SRC_ALPHA           :: SRC_ALPHA;
    SDL_BLENDFACTOR_ONE_MINUS_SRC_ALPHA :: ONE_MINUS_SRC_ALPHA;
    SDL_BLENDFACTOR_DST_COLOR           :: DST_COLOR;
    SDL_BLENDFACTOR_ONE_MINUS_DST_COLOR :: ONE_MINUS_DST_COLOR;
    SDL_BLENDFACTOR_DST_ALPHA           :: DST_ALPHA;
    SDL_BLENDFACTOR_ONE_MINUS_DST_ALPHA :: ONE_MINUS_DST_ALPHA;
}

SDL_ComposeCustomBlendMode :: (srcColorFactor: SDL_BlendFactor, dstColorFactor: SDL_BlendFactor, colorOperation: SDL_BlendOperation, srcAlphaFactor: SDL_BlendFactor, dstAlphaFactor: SDL_BlendFactor, alphaOperation: SDL_BlendOperation) -> SDL_BlendMode #foreign libSDL2;

SDL_BlitMap :: struct {}

SDL_Surface :: struct {
    flags:        Uint32 #align 4;
    format:       *SDL_PixelFormat #align 8;
    w:            s32 #align 4;
    h:            s32 #align 4;
    pitch:        s32 #align 4;
    pixels:       *void #align 8;

    userdata:     *void #align 8;

    locked:       s32 #align 4;

    list_blitmap: *void #align 8;

    clip_rect:    SDL_Rect #align 4;

    map:          *SDL_BlitMap #align 8;

    refcount:     s32 #align 4;

    #scope_module
    _:            [0] u8 #align 8; // Force SDL_Surface alignment to match the C/C++ equivalent
    #scope_export
}

SDL_blit :: #type (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #c_call;

SDL_YUV_CONVERSION_MODE :: enum u32 {
    JPEG      :: 0;
    BT601     :: 1;
    BT709     :: 2;
    AUTOMATIC :: 3;

    SDL_YUV_CONVERSION_JPEG      :: JPEG;
    SDL_YUV_CONVERSION_BT601     :: BT601;
    SDL_YUV_CONVERSION_BT709     :: BT709;
    SDL_YUV_CONVERSION_AUTOMATIC :: AUTOMATIC;
}

SDL_CreateRGBSurface :: (flags: Uint32, width: s32, height: s32, depth: s32, Rmask: Uint32, Gmask: Uint32, Bmask: Uint32, Amask: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_CreateRGBSurfaceWithFormat :: (flags: Uint32, width: s32, height: s32, depth: s32, format: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_CreateRGBSurfaceFrom :: (pixels: *void, width: s32, height: s32, depth: s32, pitch: s32, Rmask: Uint32, Gmask: Uint32, Bmask: Uint32, Amask: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_CreateRGBSurfaceWithFormatFrom :: (pixels: *void, width: s32, height: s32, depth: s32, pitch: s32, format: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_FreeSurface :: (surface: *SDL_Surface) #foreign libSDL2;

SDL_SetSurfacePalette :: (surface: *SDL_Surface, palette: *SDL_Palette) -> s32 #foreign libSDL2;

SDL_LockSurface :: (surface: *SDL_Surface) -> s32 #foreign libSDL2;

SDL_UnlockSurface :: (surface: *SDL_Surface) #foreign libSDL2;

SDL_LoadBMP_RW :: (src: *SDL_RWops, freesrc: s32) -> *SDL_Surface #foreign libSDL2;

SDL_SaveBMP_RW :: (surface: *SDL_Surface, dst: *SDL_RWops, freedst: s32) -> s32 #foreign libSDL2;

SDL_SetSurfaceRLE :: (surface: *SDL_Surface, flag: s32) -> s32 #foreign libSDL2;

SDL_HasSurfaceRLE :: (surface: *SDL_Surface) -> SDL_bool #foreign libSDL2;

SDL_SetColorKey :: (surface: *SDL_Surface, flag: s32, key: Uint32) -> s32 #foreign libSDL2;

SDL_HasColorKey :: (surface: *SDL_Surface) -> SDL_bool #foreign libSDL2;

SDL_GetColorKey :: (surface: *SDL_Surface, key: *Uint32) -> s32 #foreign libSDL2;

SDL_SetSurfaceColorMod :: (surface: *SDL_Surface, r: Uint8, g: Uint8, b: Uint8) -> s32 #foreign libSDL2;

SDL_GetSurfaceColorMod :: (surface: *SDL_Surface, r: *Uint8, g: *Uint8, b: *Uint8) -> s32 #foreign libSDL2;

SDL_SetSurfaceAlphaMod :: (surface: *SDL_Surface, alpha: Uint8) -> s32 #foreign libSDL2;

SDL_GetSurfaceAlphaMod :: (surface: *SDL_Surface, alpha: *Uint8) -> s32 #foreign libSDL2;

SDL_SetSurfaceBlendMode :: (surface: *SDL_Surface, blendMode: SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_GetSurfaceBlendMode :: (surface: *SDL_Surface, blendMode: *SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_SetClipRect :: (surface: *SDL_Surface, rect: *SDL_Rect) -> SDL_bool #foreign libSDL2;

SDL_GetClipRect :: (surface: *SDL_Surface, rect: *SDL_Rect) #foreign libSDL2;

SDL_DuplicateSurface :: (surface: *SDL_Surface) -> *SDL_Surface #foreign libSDL2;

SDL_ConvertSurface :: (src: *SDL_Surface, fmt: *SDL_PixelFormat, flags: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_ConvertSurfaceFormat :: (src: *SDL_Surface, pixel_format: Uint32, flags: Uint32) -> *SDL_Surface #foreign libSDL2;

SDL_ConvertPixels :: (width: s32, height: s32, src_format: Uint32, src: *void, src_pitch: s32, dst_format: Uint32, dst: *void, dst_pitch: s32) -> s32 #foreign libSDL2;

SDL_PremultiplyAlpha :: (width: s32, height: s32, src_format: Uint32, src: *void, src_pitch: s32, dst_format: Uint32, dst: *void, dst_pitch: s32) -> s32 #foreign libSDL2;

SDL_FillRect :: (dst: *SDL_Surface, rect: *SDL_Rect, color: Uint32) -> s32 #foreign libSDL2;

SDL_FillRects :: (dst: *SDL_Surface, rects: *SDL_Rect, count: s32, color: Uint32) -> s32 #foreign libSDL2;

SDL_UpperBlit :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_LowerBlit :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_SoftStretch :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_SoftStretchLinear :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_UpperBlitScaled :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_LowerBlitScaled :: (src: *SDL_Surface, srcrect: *SDL_Rect, dst: *SDL_Surface, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_SetYUVConversionMode :: (mode: SDL_YUV_CONVERSION_MODE) #foreign libSDL2;

SDL_GetYUVConversionMode :: () -> SDL_YUV_CONVERSION_MODE #foreign libSDL2;

SDL_GetYUVConversionModeForResolution :: (width: s32, height: s32) -> SDL_YUV_CONVERSION_MODE #foreign libSDL2;

SDL_DisplayMode :: struct {
    format:       Uint32 #align 4;
    w:            s32 #align 4;
    h:            s32 #align 4;
    refresh_rate: s32 #align 4;
    driverdata:   *void #align 8;
}

SDL_Window :: struct {}

SDL_WindowFlags :: enum u32 {
    FULLSCREEN         :: 1;
    OPENGL             :: 2;
    SHOWN              :: 4;
    HIDDEN             :: 8;
    BORDERLESS         :: 16;
    RESIZABLE          :: 32;
    MINIMIZED          :: 64;
    MAXIMIZED          :: 128;
    MOUSE_GRABBED      :: 256;
    INPUT_FOCUS        :: 512;
    MOUSE_FOCUS        :: 1024;
    FULLSCREEN_DESKTOP :: 4097;
    FOREIGN            :: 2048;
    ALLOW_HIGHDPI      :: 8192;

    MOUSE_CAPTURE      :: 16384;
    ALWAYS_ON_TOP      :: 32768;
    SKIP_TASKBAR       :: 65536;
    UTILITY            :: 131072;
    TOOLTIP            :: 262144;
    POPUP_MENU         :: 524288;
    KEYBOARD_GRABBED   :: 1048576;
    VULKAN             :: 268435456;
    METAL              :: 536870912;

    INPUT_GRABBED      :: 256;

    SDL_WINDOW_FULLSCREEN         :: FULLSCREEN;
    SDL_WINDOW_OPENGL             :: OPENGL;
    SDL_WINDOW_SHOWN              :: SHOWN;
    SDL_WINDOW_HIDDEN             :: HIDDEN;
    SDL_WINDOW_BORDERLESS         :: BORDERLESS;
    SDL_WINDOW_RESIZABLE          :: RESIZABLE;
    SDL_WINDOW_MINIMIZED          :: MINIMIZED;
    SDL_WINDOW_MAXIMIZED          :: MAXIMIZED;
    SDL_WINDOW_MOUSE_GRABBED      :: MOUSE_GRABBED;
    SDL_WINDOW_INPUT_FOCUS        :: INPUT_FOCUS;
    SDL_WINDOW_MOUSE_FOCUS        :: MOUSE_FOCUS;
    SDL_WINDOW_FULLSCREEN_DESKTOP :: FULLSCREEN_DESKTOP;
    SDL_WINDOW_FOREIGN            :: FOREIGN;
    SDL_WINDOW_ALLOW_HIGHDPI      :: ALLOW_HIGHDPI;

    SDL_WINDOW_MOUSE_CAPTURE      :: MOUSE_CAPTURE;
    SDL_WINDOW_ALWAYS_ON_TOP      :: ALWAYS_ON_TOP;
    SDL_WINDOW_SKIP_TASKBAR       :: SKIP_TASKBAR;
    SDL_WINDOW_UTILITY            :: UTILITY;
    SDL_WINDOW_TOOLTIP            :: TOOLTIP;
    SDL_WINDOW_POPUP_MENU         :: POPUP_MENU;
    SDL_WINDOW_KEYBOARD_GRABBED   :: KEYBOARD_GRABBED;
    SDL_WINDOW_VULKAN             :: VULKAN;
    SDL_WINDOW_METAL              :: METAL;

    SDL_WINDOW_INPUT_GRABBED      :: INPUT_GRABBED;
}

SDL_WindowEventID :: enum u32 {
    NONE            :: 0;
    SHOWN           :: 1;
    HIDDEN          :: 2;
    EXPOSED         :: 3;

    MOVED           :: 4;

    RESIZED         :: 5;
    SIZE_CHANGED    :: 6;

    MINIMIZED       :: 7;
    MAXIMIZED       :: 8;
    RESTORED        :: 9;

    ENTER           :: 10;
    LEAVE           :: 11;
    FOCUS_GAINED    :: 12;
    FOCUS_LOST      :: 13;
    CLOSE           :: 14;
    TAKE_FOCUS      :: 15;
    HIT_TEST        :: 16;
    ICCPROF_CHANGED :: 17;
    DISPLAY_CHANGED :: 18;

    SDL_WINDOWEVENT_NONE            :: NONE;
    SDL_WINDOWEVENT_SHOWN           :: SHOWN;
    SDL_WINDOWEVENT_HIDDEN          :: HIDDEN;
    SDL_WINDOWEVENT_EXPOSED         :: EXPOSED;

    SDL_WINDOWEVENT_MOVED           :: MOVED;

    SDL_WINDOWEVENT_RESIZED         :: RESIZED;
    SDL_WINDOWEVENT_SIZE_CHANGED    :: SIZE_CHANGED;

    SDL_WINDOWEVENT_MINIMIZED       :: MINIMIZED;
    SDL_WINDOWEVENT_MAXIMIZED       :: MAXIMIZED;
    SDL_WINDOWEVENT_RESTORED        :: RESTORED;

    SDL_WINDOWEVENT_ENTER           :: ENTER;
    SDL_WINDOWEVENT_LEAVE           :: LEAVE;
    SDL_WINDOWEVENT_FOCUS_GAINED    :: FOCUS_GAINED;
    SDL_WINDOWEVENT_FOCUS_LOST      :: FOCUS_LOST;
    SDL_WINDOWEVENT_CLOSE           :: CLOSE;
    SDL_WINDOWEVENT_TAKE_FOCUS      :: TAKE_FOCUS;
    SDL_WINDOWEVENT_HIT_TEST        :: HIT_TEST;
    SDL_WINDOWEVENT_ICCPROF_CHANGED :: ICCPROF_CHANGED;
    SDL_WINDOWEVENT_DISPLAY_CHANGED :: DISPLAY_CHANGED;
}

SDL_DisplayEventID :: enum u32 {
    NONE         :: 0;
    ORIENTATION  :: 1;
    CONNECTED    :: 2;
    DISCONNECTED :: 3;
    MOVED        :: 4;

    SDL_DISPLAYEVENT_NONE         :: NONE;
    SDL_DISPLAYEVENT_ORIENTATION  :: ORIENTATION;
    SDL_DISPLAYEVENT_CONNECTED    :: CONNECTED;
    SDL_DISPLAYEVENT_DISCONNECTED :: DISCONNECTED;
    SDL_DISPLAYEVENT_MOVED        :: MOVED;
}

SDL_DisplayOrientation :: enum u32 {
    UNKNOWN           :: 0;
    LANDSCAPE         :: 1;
    LANDSCAPE_FLIPPED :: 2;
    PORTRAIT          :: 3;
    PORTRAIT_FLIPPED  :: 4;

    SDL_ORIENTATION_UNKNOWN           :: UNKNOWN;
    SDL_ORIENTATION_LANDSCAPE         :: LANDSCAPE;
    SDL_ORIENTATION_LANDSCAPE_FLIPPED :: LANDSCAPE_FLIPPED;
    SDL_ORIENTATION_PORTRAIT          :: PORTRAIT;
    SDL_ORIENTATION_PORTRAIT_FLIPPED  :: PORTRAIT_FLIPPED;
}

SDL_FlashOperation :: enum u32 {
    CANCEL        :: 0;
    BRIEFLY       :: 1;
    UNTIL_FOCUSED :: 2;

    SDL_FLASH_CANCEL        :: CANCEL;
    SDL_FLASH_BRIEFLY       :: BRIEFLY;
    SDL_FLASH_UNTIL_FOCUSED :: UNTIL_FOCUSED;
}

SDL_GLContext :: *void;

SDL_GLattr :: enum u32 {
    RED_SIZE                   :: 0;
    GREEN_SIZE                 :: 1;
    BLUE_SIZE                  :: 2;
    ALPHA_SIZE                 :: 3;
    BUFFER_SIZE                :: 4;
    DOUBLEBUFFER               :: 5;
    DEPTH_SIZE                 :: 6;
    STENCIL_SIZE               :: 7;
    ACCUM_RED_SIZE             :: 8;
    ACCUM_GREEN_SIZE           :: 9;
    ACCUM_BLUE_SIZE            :: 10;
    ACCUM_ALPHA_SIZE           :: 11;
    STEREO                     :: 12;
    MULTISAMPLEBUFFERS         :: 13;
    MULTISAMPLESAMPLES         :: 14;
    ACCELERATED_VISUAL         :: 15;
    RETAINED_BACKING           :: 16;
    CONTEXT_MAJOR_VERSION      :: 17;
    CONTEXT_MINOR_VERSION      :: 18;
    CONTEXT_EGL                :: 19;
    CONTEXT_FLAGS              :: 20;
    CONTEXT_PROFILE_MASK       :: 21;
    SHARE_WITH_CURRENT_CONTEXT :: 22;
    FRAMEBUFFER_SRGB_CAPABLE   :: 23;
    CONTEXT_RELEASE_BEHAVIOR   :: 24;
    CONTEXT_RESET_NOTIFICATION :: 25;
    CONTEXT_NO_ERROR           :: 26;
    FLOATBUFFERS               :: 27;

    SDL_GL_RED_SIZE                   :: RED_SIZE;
    SDL_GL_GREEN_SIZE                 :: GREEN_SIZE;
    SDL_GL_BLUE_SIZE                  :: BLUE_SIZE;
    SDL_GL_ALPHA_SIZE                 :: ALPHA_SIZE;
    SDL_GL_BUFFER_SIZE                :: BUFFER_SIZE;
    SDL_GL_DOUBLEBUFFER               :: DOUBLEBUFFER;
    SDL_GL_DEPTH_SIZE                 :: DEPTH_SIZE;
    SDL_GL_STENCIL_SIZE               :: STENCIL_SIZE;
    SDL_GL_ACCUM_RED_SIZE             :: ACCUM_RED_SIZE;
    SDL_GL_ACCUM_GREEN_SIZE           :: ACCUM_GREEN_SIZE;
    SDL_GL_ACCUM_BLUE_SIZE            :: ACCUM_BLUE_SIZE;
    SDL_GL_ACCUM_ALPHA_SIZE           :: ACCUM_ALPHA_SIZE;
    SDL_GL_STEREO                     :: STEREO;
    SDL_GL_MULTISAMPLEBUFFERS         :: MULTISAMPLEBUFFERS;
    SDL_GL_MULTISAMPLESAMPLES         :: MULTISAMPLESAMPLES;
    SDL_GL_ACCELERATED_VISUAL         :: ACCELERATED_VISUAL;
    SDL_GL_RETAINED_BACKING           :: RETAINED_BACKING;
    SDL_GL_CONTEXT_MAJOR_VERSION      :: CONTEXT_MAJOR_VERSION;
    SDL_GL_CONTEXT_MINOR_VERSION      :: CONTEXT_MINOR_VERSION;
    SDL_GL_CONTEXT_EGL                :: CONTEXT_EGL;
    SDL_GL_CONTEXT_FLAGS              :: CONTEXT_FLAGS;
    SDL_GL_CONTEXT_PROFILE_MASK       :: CONTEXT_PROFILE_MASK;
    SDL_GL_SHARE_WITH_CURRENT_CONTEXT :: SHARE_WITH_CURRENT_CONTEXT;
    SDL_GL_FRAMEBUFFER_SRGB_CAPABLE   :: FRAMEBUFFER_SRGB_CAPABLE;
    SDL_GL_CONTEXT_RELEASE_BEHAVIOR   :: CONTEXT_RELEASE_BEHAVIOR;
    SDL_GL_CONTEXT_RESET_NOTIFICATION :: CONTEXT_RESET_NOTIFICATION;
    SDL_GL_CONTEXT_NO_ERROR           :: CONTEXT_NO_ERROR;
    SDL_GL_FLOATBUFFERS               :: FLOATBUFFERS;
}

SDL_GLprofile :: enum u32 {
    CORE          :: 1;
    COMPATIBILITY :: 2;
    ES            :: 4;

    SDL_GL_CONTEXT_PROFILE_CORE          :: CORE;
    SDL_GL_CONTEXT_PROFILE_COMPATIBILITY :: COMPATIBILITY;
    SDL_GL_CONTEXT_PROFILE_ES            :: ES;
}

SDL_GLcontextFlag :: enum u32 {
    DEBUG_FLAG              :: 1;
    FORWARD_COMPATIBLE_FLAG :: 2;
    ROBUST_ACCESS_FLAG      :: 4;
    RESET_ISOLATION_FLAG    :: 8;

    SDL_GL_CONTEXT_DEBUG_FLAG              :: DEBUG_FLAG;
    SDL_GL_CONTEXT_FORWARD_COMPATIBLE_FLAG :: FORWARD_COMPATIBLE_FLAG;
    SDL_GL_CONTEXT_ROBUST_ACCESS_FLAG      :: ROBUST_ACCESS_FLAG;
    SDL_GL_CONTEXT_RESET_ISOLATION_FLAG    :: RESET_ISOLATION_FLAG;
}

SDL_GLcontextReleaseFlag :: enum u32 {
    NONE  :: 0;
    FLUSH :: 1;

    SDL_GL_CONTEXT_RELEASE_BEHAVIOR_NONE  :: NONE;
    SDL_GL_CONTEXT_RELEASE_BEHAVIOR_FLUSH :: FLUSH;
}

SDL_GLContextResetNotification :: enum u32 {
    NO_NOTIFICATION :: 0;
    LOSE_CONTEXT    :: 1;

    SDL_GL_CONTEXT_RESET_NO_NOTIFICATION :: NO_NOTIFICATION;
    SDL_GL_CONTEXT_RESET_LOSE_CONTEXT    :: LOSE_CONTEXT;
}

SDL_GetNumVideoDrivers :: () -> s32 #foreign libSDL2;

SDL_GetVideoDriver :: (index: s32) -> *s8 #foreign libSDL2;

SDL_VideoInit :: (driver_name: *s8) -> s32 #foreign libSDL2;

SDL_VideoQuit :: () #foreign libSDL2;

SDL_GetCurrentVideoDriver :: () -> *s8 #foreign libSDL2;

SDL_GetNumVideoDisplays :: () -> s32 #foreign libSDL2;

SDL_GetDisplayName :: (displayIndex: s32) -> *s8 #foreign libSDL2;

SDL_GetDisplayBounds :: (displayIndex: s32, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_GetDisplayUsableBounds :: (displayIndex: s32, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_GetDisplayDPI :: (displayIndex: s32, ddpi: *float32, hdpi: *float32, vdpi: *float32) -> s32 #foreign libSDL2;

SDL_GetDisplayOrientation :: (displayIndex: s32) -> SDL_DisplayOrientation #foreign libSDL2;

SDL_GetNumDisplayModes :: (displayIndex: s32) -> s32 #foreign libSDL2;

SDL_GetDisplayMode :: (displayIndex: s32, modeIndex: s32, mode: *SDL_DisplayMode) -> s32 #foreign libSDL2;

SDL_GetDesktopDisplayMode :: (displayIndex: s32, mode: *SDL_DisplayMode) -> s32 #foreign libSDL2;

SDL_GetCurrentDisplayMode :: (displayIndex: s32, mode: *SDL_DisplayMode) -> s32 #foreign libSDL2;

SDL_GetClosestDisplayMode :: (displayIndex: s32, mode: *SDL_DisplayMode, closest: *SDL_DisplayMode) -> *SDL_DisplayMode #foreign libSDL2;

SDL_GetPointDisplayIndex :: (point: *SDL_Point) -> s32 #foreign libSDL2;

SDL_GetRectDisplayIndex :: (rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_GetWindowDisplayIndex :: (window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_SetWindowDisplayMode :: (window: *SDL_Window, mode: *SDL_DisplayMode) -> s32 #foreign libSDL2;

SDL_GetWindowDisplayMode :: (window: *SDL_Window, mode: *SDL_DisplayMode) -> s32 #foreign libSDL2;

SDL_GetWindowICCProfile :: (window: *SDL_Window, size: *u64) -> *void #foreign libSDL2;

SDL_GetWindowPixelFormat :: (window: *SDL_Window) -> Uint32 #foreign libSDL2;

SDL_CreateWindow :: (title: *u8, x: s32, y: s32, w: s32, h: s32, flags: Uint32) -> *SDL_Window #foreign libSDL2;

SDL_CreateWindowFrom :: (data: *void) -> *SDL_Window #foreign libSDL2;

SDL_GetWindowID :: (window: *SDL_Window) -> Uint32 #foreign libSDL2;

SDL_GetWindowFromID :: (id: Uint32) -> *SDL_Window #foreign libSDL2;

SDL_GetWindowFlags :: (window: *SDL_Window) -> Uint32 #foreign libSDL2;

SDL_SetWindowTitle :: (window: *SDL_Window, title: *u8) #foreign libSDL2;

SDL_GetWindowTitle :: (window: *SDL_Window) -> *u8 #foreign libSDL2;

SDL_SetWindowIcon :: (window: *SDL_Window, icon: *SDL_Surface) #foreign libSDL2;

SDL_SetWindowData :: (window: *SDL_Window, name: *s8, userdata: *void) -> *void #foreign libSDL2;

SDL_GetWindowData :: (window: *SDL_Window, name: *s8) -> *void #foreign libSDL2;

SDL_SetWindowPosition :: (window: *SDL_Window, x: s32, y: s32) #foreign libSDL2;

SDL_GetWindowPosition :: (window: *SDL_Window, x: *s32, y: *s32) #foreign libSDL2;

SDL_SetWindowSize :: (window: *SDL_Window, w: s32, h: s32) #foreign libSDL2;

SDL_GetWindowSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_GetWindowBordersSize :: (window: *SDL_Window, top: *s32, left: *s32, bottom: *s32, right: *s32) -> s32 #foreign libSDL2;

SDL_GetWindowSizeInPixels :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_SetWindowMinimumSize :: (window: *SDL_Window, min_w: s32, min_h: s32) #foreign libSDL2;

SDL_GetWindowMinimumSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_SetWindowMaximumSize :: (window: *SDL_Window, max_w: s32, max_h: s32) #foreign libSDL2;

SDL_GetWindowMaximumSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_SetWindowBordered :: (window: *SDL_Window, bordered: SDL_bool) #foreign libSDL2;

SDL_SetWindowResizable :: (window: *SDL_Window, resizable: SDL_bool) #foreign libSDL2;

SDL_SetWindowAlwaysOnTop :: (window: *SDL_Window, on_top: SDL_bool) #foreign libSDL2;

SDL_ShowWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_HideWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_RaiseWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_MaximizeWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_MinimizeWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_RestoreWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_SetWindowFullscreen :: (window: *SDL_Window, flags: Uint32) -> s32 #foreign libSDL2;

SDL_HasWindowSurface :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

SDL_GetWindowSurface :: (window: *SDL_Window) -> *SDL_Surface #foreign libSDL2;

SDL_UpdateWindowSurface :: (window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_UpdateWindowSurfaceRects :: (window: *SDL_Window, rects: *SDL_Rect, numrects: s32) -> s32 #foreign libSDL2;

SDL_DestroyWindowSurface :: (window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_SetWindowGrab :: (window: *SDL_Window, grabbed: SDL_bool) #foreign libSDL2;

SDL_SetWindowKeyboardGrab :: (window: *SDL_Window, grabbed: SDL_bool) #foreign libSDL2;

SDL_SetWindowMouseGrab :: (window: *SDL_Window, grabbed: SDL_bool) #foreign libSDL2;

SDL_GetWindowGrab :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

SDL_GetWindowKeyboardGrab :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

SDL_GetWindowMouseGrab :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

SDL_GetGrabbedWindow :: () -> *SDL_Window #foreign libSDL2;

SDL_SetWindowMouseRect :: (window: *SDL_Window, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_GetWindowMouseRect :: (window: *SDL_Window) -> *SDL_Rect #foreign libSDL2;

SDL_SetWindowBrightness :: (window: *SDL_Window, brightness: float32) -> s32 #foreign libSDL2;

SDL_GetWindowBrightness :: (window: *SDL_Window) -> float32 #foreign libSDL2;

SDL_SetWindowOpacity :: (window: *SDL_Window, opacity: float32) -> s32 #foreign libSDL2;

SDL_GetWindowOpacity :: (window: *SDL_Window, out_opacity: *float32) -> s32 #foreign libSDL2;

SDL_SetWindowModalFor :: (modal_window: *SDL_Window, parent_window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_SetWindowInputFocus :: (window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_SetWindowGammaRamp :: (window: *SDL_Window, red: *Uint16, green: *Uint16, blue: *Uint16) -> s32 #foreign libSDL2;

SDL_GetWindowGammaRamp :: (window: *SDL_Window, red: *Uint16, green: *Uint16, blue: *Uint16) -> s32 #foreign libSDL2;

SDL_HitTestResult :: enum u32 {
    NORMAL             :: 0;
    DRAGGABLE          :: 1;
    RESIZE_TOPLEFT     :: 2;
    RESIZE_TOP         :: 3;
    RESIZE_TOPRIGHT    :: 4;
    RESIZE_RIGHT       :: 5;
    RESIZE_BOTTOMRIGHT :: 6;
    RESIZE_BOTTOM      :: 7;
    RESIZE_BOTTOMLEFT  :: 8;
    RESIZE_LEFT        :: 9;

    SDL_HITTEST_NORMAL             :: NORMAL;
    SDL_HITTEST_DRAGGABLE          :: DRAGGABLE;
    SDL_HITTEST_RESIZE_TOPLEFT     :: RESIZE_TOPLEFT;
    SDL_HITTEST_RESIZE_TOP         :: RESIZE_TOP;
    SDL_HITTEST_RESIZE_TOPRIGHT    :: RESIZE_TOPRIGHT;
    SDL_HITTEST_RESIZE_RIGHT       :: RESIZE_RIGHT;
    SDL_HITTEST_RESIZE_BOTTOMRIGHT :: RESIZE_BOTTOMRIGHT;
    SDL_HITTEST_RESIZE_BOTTOM      :: RESIZE_BOTTOM;
    SDL_HITTEST_RESIZE_BOTTOMLEFT  :: RESIZE_BOTTOMLEFT;
    SDL_HITTEST_RESIZE_LEFT        :: RESIZE_LEFT;
}

SDL_HitTest :: #type (win: *SDL_Window, area: *SDL_Point, data: *void) -> SDL_HitTestResult #c_call;

SDL_SetWindowHitTest :: (window: *SDL_Window, callback: SDL_HitTest, callback_data: *void) -> s32 #foreign libSDL2;

SDL_FlashWindow :: (window: *SDL_Window, operation: SDL_FlashOperation) -> s32 #foreign libSDL2;

SDL_DestroyWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_IsScreenSaverEnabled :: () -> SDL_bool #foreign libSDL2;

SDL_EnableScreenSaver :: () #foreign libSDL2;

SDL_DisableScreenSaver :: () #foreign libSDL2;

SDL_GL_LoadLibrary :: (path: *s8) -> s32 #foreign libSDL2;

SDL_GL_GetProcAddress :: (proc: *u8) -> *void #foreign libSDL2;

SDL_GL_UnloadLibrary :: () #foreign libSDL2;

SDL_GL_ExtensionSupported :: (extension: *s8) -> SDL_bool #foreign libSDL2;

SDL_GL_ResetAttributes :: () #foreign libSDL2;

SDL_GL_SetAttribute :: (attr: SDL_GLattr, value: s32) -> s32 #foreign libSDL2;

SDL_GL_GetAttribute :: (attr: SDL_GLattr, value: *s32) -> s32 #foreign libSDL2;

SDL_GL_CreateContext :: (window: *SDL_Window) -> SDL_GLContext #foreign libSDL2;

SDL_GL_MakeCurrent :: (window: *SDL_Window, _context: SDL_GLContext) -> s32 #foreign libSDL2;

SDL_GL_GetCurrentWindow :: () -> *SDL_Window #foreign libSDL2;

SDL_GL_GetCurrentContext :: () -> SDL_GLContext #foreign libSDL2;

SDL_GL_GetDrawableSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_GL_SetSwapInterval :: (interval: s32) -> s32 #foreign libSDL2;

SDL_GL_GetSwapInterval :: () -> s32 #foreign libSDL2;

SDL_GL_SwapWindow :: (window: *SDL_Window) #foreign libSDL2;

SDL_GL_DeleteContext :: (_context: SDL_GLContext) #foreign libSDL2;

SDL_Scancode :: enum u32 {
    SCANCODE_UNKNOWN            :: 0;

    SCANCODE_A                  :: 4;
    SCANCODE_B                  :: 5;
    SCANCODE_C                  :: 6;
    SCANCODE_D                  :: 7;
    SCANCODE_E                  :: 8;
    SCANCODE_F                  :: 9;
    SCANCODE_G                  :: 10;
    SCANCODE_H                  :: 11;
    SCANCODE_I                  :: 12;
    SCANCODE_J                  :: 13;
    SCANCODE_K                  :: 14;
    SCANCODE_L                  :: 15;
    SCANCODE_M                  :: 16;
    SCANCODE_N                  :: 17;
    SCANCODE_O                  :: 18;
    SCANCODE_P                  :: 19;
    SCANCODE_Q                  :: 20;
    SCANCODE_R                  :: 21;
    SCANCODE_S                  :: 22;
    SCANCODE_T                  :: 23;
    SCANCODE_U                  :: 24;
    SCANCODE_V                  :: 25;
    SCANCODE_W                  :: 26;
    SCANCODE_X                  :: 27;
    SCANCODE_Y                  :: 28;
    SCANCODE_Z                  :: 29;

    SCANCODE_1                  :: 30;
    SCANCODE_2                  :: 31;
    SCANCODE_3                  :: 32;
    SCANCODE_4                  :: 33;
    SCANCODE_5                  :: 34;
    SCANCODE_6                  :: 35;
    SCANCODE_7                  :: 36;
    SCANCODE_8                  :: 37;
    SCANCODE_9                  :: 38;
    SCANCODE_0                  :: 39;

    SCANCODE_RETURN             :: 40;
    SCANCODE_ESCAPE             :: 41;
    SCANCODE_BACKSPACE          :: 42;
    SCANCODE_TAB                :: 43;
    SCANCODE_SPACE              :: 44;

    SCANCODE_MINUS              :: 45;
    SCANCODE_EQUALS             :: 46;
    SCANCODE_LEFTBRACKET        :: 47;
    SCANCODE_RIGHTBRACKET       :: 48;
    SCANCODE_BACKSLASH          :: 49;

    SCANCODE_NONUSHASH          :: 50;

    SCANCODE_SEMICOLON          :: 51;
    SCANCODE_APOSTROPHE         :: 52;
    SCANCODE_GRAVE              :: 53;

    SCANCODE_COMMA              :: 54;
    SCANCODE_PERIOD             :: 55;
    SCANCODE_SLASH              :: 56;

    SCANCODE_CAPSLOCK           :: 57;

    SCANCODE_F1                 :: 58;
    SCANCODE_F2                 :: 59;
    SCANCODE_F3                 :: 60;
    SCANCODE_F4                 :: 61;
    SCANCODE_F5                 :: 62;
    SCANCODE_F6                 :: 63;
    SCANCODE_F7                 :: 64;
    SCANCODE_F8                 :: 65;
    SCANCODE_F9                 :: 66;
    SCANCODE_F10                :: 67;
    SCANCODE_F11                :: 68;
    SCANCODE_F12                :: 69;

    SCANCODE_PRINTSCREEN        :: 70;
    SCANCODE_SCROLLLOCK         :: 71;
    SCANCODE_PAUSE              :: 72;
    SCANCODE_INSERT             :: 73;

    SCANCODE_HOME               :: 74;
    SCANCODE_PAGEUP             :: 75;
    SCANCODE_DELETE             :: 76;
    SCANCODE_END                :: 77;
    SCANCODE_PAGEDOWN           :: 78;
    SCANCODE_RIGHT              :: 79;
    SCANCODE_LEFT               :: 80;
    SCANCODE_DOWN               :: 81;
    SCANCODE_UP                 :: 82;

    SCANCODE_NUMLOCKCLEAR       :: 83;

    SCANCODE_KP_DIVIDE          :: 84;
    SCANCODE_KP_MULTIPLY        :: 85;
    SCANCODE_KP_MINUS           :: 86;
    SCANCODE_KP_PLUS            :: 87;
    SCANCODE_KP_ENTER           :: 88;
    SCANCODE_KP_1               :: 89;
    SCANCODE_KP_2               :: 90;
    SCANCODE_KP_3               :: 91;
    SCANCODE_KP_4               :: 92;
    SCANCODE_KP_5               :: 93;
    SCANCODE_KP_6               :: 94;
    SCANCODE_KP_7               :: 95;
    SCANCODE_KP_8               :: 96;
    SCANCODE_KP_9               :: 97;
    SCANCODE_KP_0               :: 98;
    SCANCODE_KP_PERIOD          :: 99;

    SCANCODE_NONUSBACKSLASH     :: 100;

    SCANCODE_APPLICATION        :: 101;
    SCANCODE_POWER              :: 102;

    SCANCODE_KP_EQUALS          :: 103;
    SCANCODE_F13                :: 104;
    SCANCODE_F14                :: 105;
    SCANCODE_F15                :: 106;
    SCANCODE_F16                :: 107;
    SCANCODE_F17                :: 108;
    SCANCODE_F18                :: 109;
    SCANCODE_F19                :: 110;
    SCANCODE_F20                :: 111;
    SCANCODE_F21                :: 112;
    SCANCODE_F22                :: 113;
    SCANCODE_F23                :: 114;
    SCANCODE_F24                :: 115;
    SCANCODE_EXECUTE            :: 116;
    SCANCODE_HELP               :: 117;
    SCANCODE_MENU               :: 118;
    SCANCODE_SELECT             :: 119;
    SCANCODE_STOP               :: 120;
    SCANCODE_AGAIN              :: 121;
    SCANCODE_UNDO               :: 122;
    SCANCODE_CUT                :: 123;
    SCANCODE_COPY               :: 124;
    SCANCODE_PASTE              :: 125;
    SCANCODE_FIND               :: 126;
    SCANCODE_MUTE               :: 127;
    SCANCODE_VOLUMEUP           :: 128;
    SCANCODE_VOLUMEDOWN         :: 129;

    SCANCODE_KP_COMMA           :: 133;
    SCANCODE_KP_EQUALSAS400     :: 134;

    SCANCODE_INTERNATIONAL1     :: 135;

    SCANCODE_INTERNATIONAL2     :: 136;
    SCANCODE_INTERNATIONAL3     :: 137;
    SCANCODE_INTERNATIONAL4     :: 138;
    SCANCODE_INTERNATIONAL5     :: 139;
    SCANCODE_INTERNATIONAL6     :: 140;
    SCANCODE_INTERNATIONAL7     :: 141;
    SCANCODE_INTERNATIONAL8     :: 142;
    SCANCODE_INTERNATIONAL9     :: 143;
    SCANCODE_LANG1              :: 144;
    SCANCODE_LANG2              :: 145;
    SCANCODE_LANG3              :: 146;
    SCANCODE_LANG4              :: 147;
    SCANCODE_LANG5              :: 148;
    SCANCODE_LANG6              :: 149;
    SCANCODE_LANG7              :: 150;
    SCANCODE_LANG8              :: 151;
    SCANCODE_LANG9              :: 152;

    SCANCODE_ALTERASE           :: 153;
    SCANCODE_SYSREQ             :: 154;
    SCANCODE_CANCEL             :: 155;
    SCANCODE_CLEAR              :: 156;
    SCANCODE_PRIOR              :: 157;
    SCANCODE_RETURN2            :: 158;
    SCANCODE_SEPARATOR          :: 159;
    SCANCODE_OUT                :: 160;
    SCANCODE_OPER               :: 161;
    SCANCODE_CLEARAGAIN         :: 162;
    SCANCODE_CRSEL              :: 163;
    SCANCODE_EXSEL              :: 164;

    SCANCODE_KP_00              :: 176;
    SCANCODE_KP_000             :: 177;
    SCANCODE_THOUSANDSSEPARATOR :: 178;
    SCANCODE_DECIMALSEPARATOR   :: 179;
    SCANCODE_CURRENCYUNIT       :: 180;
    SCANCODE_CURRENCYSUBUNIT    :: 181;
    SCANCODE_KP_LEFTPAREN       :: 182;
    SCANCODE_KP_RIGHTPAREN      :: 183;
    SCANCODE_KP_LEFTBRACE       :: 184;
    SCANCODE_KP_RIGHTBRACE      :: 185;
    SCANCODE_KP_TAB             :: 186;
    SCANCODE_KP_BACKSPACE       :: 187;
    SCANCODE_KP_A               :: 188;
    SCANCODE_KP_B               :: 189;
    SCANCODE_KP_C               :: 190;
    SCANCODE_KP_D               :: 191;
    SCANCODE_KP_E               :: 192;
    SCANCODE_KP_F               :: 193;
    SCANCODE_KP_XOR             :: 194;
    SCANCODE_KP_POWER           :: 195;
    SCANCODE_KP_PERCENT         :: 196;
    SCANCODE_KP_LESS            :: 197;
    SCANCODE_KP_GREATER         :: 198;
    SCANCODE_KP_AMPERSAND       :: 199;
    SCANCODE_KP_DBLAMPERSAND    :: 200;
    SCANCODE_KP_VERTICALBAR     :: 201;
    SCANCODE_KP_DBLVERTICALBAR  :: 202;
    SCANCODE_KP_COLON           :: 203;
    SCANCODE_KP_HASH            :: 204;
    SCANCODE_KP_SPACE           :: 205;
    SCANCODE_KP_AT              :: 206;
    SCANCODE_KP_EXCLAM          :: 207;
    SCANCODE_KP_MEMSTORE        :: 208;
    SCANCODE_KP_MEMRECALL       :: 209;
    SCANCODE_KP_MEMCLEAR        :: 210;
    SCANCODE_KP_MEMADD          :: 211;
    SCANCODE_KP_MEMSUBTRACT     :: 212;
    SCANCODE_KP_MEMMULTIPLY     :: 213;
    SCANCODE_KP_MEMDIVIDE       :: 214;
    SCANCODE_KP_PLUSMINUS       :: 215;
    SCANCODE_KP_CLEAR           :: 216;
    SCANCODE_KP_CLEARENTRY      :: 217;
    SCANCODE_KP_BINARY          :: 218;
    SCANCODE_KP_OCTAL           :: 219;
    SCANCODE_KP_DECIMAL         :: 220;
    SCANCODE_KP_HEXADECIMAL     :: 221;

    SCANCODE_LCTRL              :: 224;
    SCANCODE_LSHIFT             :: 225;
    SCANCODE_LALT               :: 226;
    SCANCODE_LGUI               :: 227;
    SCANCODE_RCTRL              :: 228;
    SCANCODE_RSHIFT             :: 229;
    SCANCODE_RALT               :: 230;
    SCANCODE_RGUI               :: 231;

    SCANCODE_MODE               :: 257;

    SCANCODE_AUDIONEXT          :: 258;
    SCANCODE_AUDIOPREV          :: 259;
    SCANCODE_AUDIOSTOP          :: 260;
    SCANCODE_AUDIOPLAY          :: 261;
    SCANCODE_AUDIOMUTE          :: 262;
    SCANCODE_MEDIASELECT        :: 263;
    SCANCODE_WWW                :: 264;
    SCANCODE_MAIL               :: 265;
    SCANCODE_CALCULATOR         :: 266;
    SCANCODE_COMPUTER           :: 267;
    SCANCODE_AC_SEARCH          :: 268;
    SCANCODE_AC_HOME            :: 269;
    SCANCODE_AC_BACK            :: 270;
    SCANCODE_AC_FORWARD         :: 271;
    SCANCODE_AC_STOP            :: 272;
    SCANCODE_AC_REFRESH         :: 273;
    SCANCODE_AC_BOOKMARKS       :: 274;

    SCANCODE_BRIGHTNESSDOWN     :: 275;
    SCANCODE_BRIGHTNESSUP       :: 276;
    SCANCODE_DISPLAYSWITCH      :: 277;

    SCANCODE_KBDILLUMTOGGLE     :: 278;
    SCANCODE_KBDILLUMDOWN       :: 279;
    SCANCODE_KBDILLUMUP         :: 280;
    SCANCODE_EJECT              :: 281;
    SCANCODE_SLEEP              :: 282;

    SCANCODE_APP1               :: 283;
    SCANCODE_APP2               :: 284;

    SCANCODE_AUDIOREWIND        :: 285;
    SCANCODE_AUDIOFASTFORWARD   :: 286;

    SCANCODE_SOFTLEFT           :: 287;

    SCANCODE_SOFTRIGHT          :: 288;

    SCANCODE_CALL               :: 289;
    SCANCODE_ENDCALL            :: 290;

    NUM_SCANCODES               :: 512;

    SDL_SCANCODE_UNKNOWN            :: SCANCODE_UNKNOWN;

    SDL_SCANCODE_A                  :: SCANCODE_A;
    SDL_SCANCODE_B                  :: SCANCODE_B;
    SDL_SCANCODE_C                  :: SCANCODE_C;
    SDL_SCANCODE_D                  :: SCANCODE_D;
    SDL_SCANCODE_E                  :: SCANCODE_E;
    SDL_SCANCODE_F                  :: SCANCODE_F;
    SDL_SCANCODE_G                  :: SCANCODE_G;
    SDL_SCANCODE_H                  :: SCANCODE_H;
    SDL_SCANCODE_I                  :: SCANCODE_I;
    SDL_SCANCODE_J                  :: SCANCODE_J;
    SDL_SCANCODE_K                  :: SCANCODE_K;
    SDL_SCANCODE_L                  :: SCANCODE_L;
    SDL_SCANCODE_M                  :: SCANCODE_M;
    SDL_SCANCODE_N                  :: SCANCODE_N;
    SDL_SCANCODE_O                  :: SCANCODE_O;
    SDL_SCANCODE_P                  :: SCANCODE_P;
    SDL_SCANCODE_Q                  :: SCANCODE_Q;
    SDL_SCANCODE_R                  :: SCANCODE_R;
    SDL_SCANCODE_S                  :: SCANCODE_S;
    SDL_SCANCODE_T                  :: SCANCODE_T;
    SDL_SCANCODE_U                  :: SCANCODE_U;
    SDL_SCANCODE_V                  :: SCANCODE_V;
    SDL_SCANCODE_W                  :: SCANCODE_W;
    SDL_SCANCODE_X                  :: SCANCODE_X;
    SDL_SCANCODE_Y                  :: SCANCODE_Y;
    SDL_SCANCODE_Z                  :: SCANCODE_Z;

    SDL_SCANCODE_1                  :: SCANCODE_1;
    SDL_SCANCODE_2                  :: SCANCODE_2;
    SDL_SCANCODE_3                  :: SCANCODE_3;
    SDL_SCANCODE_4                  :: SCANCODE_4;
    SDL_SCANCODE_5                  :: SCANCODE_5;
    SDL_SCANCODE_6                  :: SCANCODE_6;
    SDL_SCANCODE_7                  :: SCANCODE_7;
    SDL_SCANCODE_8                  :: SCANCODE_8;
    SDL_SCANCODE_9                  :: SCANCODE_9;
    SDL_SCANCODE_0                  :: SCANCODE_0;

    SDL_SCANCODE_RETURN             :: SCANCODE_RETURN;
    SDL_SCANCODE_ESCAPE             :: SCANCODE_ESCAPE;
    SDL_SCANCODE_BACKSPACE          :: SCANCODE_BACKSPACE;
    SDL_SCANCODE_TAB                :: SCANCODE_TAB;
    SDL_SCANCODE_SPACE              :: SCANCODE_SPACE;

    SDL_SCANCODE_MINUS              :: SCANCODE_MINUS;
    SDL_SCANCODE_EQUALS             :: SCANCODE_EQUALS;
    SDL_SCANCODE_LEFTBRACKET        :: SCANCODE_LEFTBRACKET;
    SDL_SCANCODE_RIGHTBRACKET       :: SCANCODE_RIGHTBRACKET;
    SDL_SCANCODE_BACKSLASH          :: SCANCODE_BACKSLASH;

    SDL_SCANCODE_NONUSHASH          :: SCANCODE_NONUSHASH;

    SDL_SCANCODE_SEMICOLON          :: SCANCODE_SEMICOLON;
    SDL_SCANCODE_APOSTROPHE         :: SCANCODE_APOSTROPHE;
    SDL_SCANCODE_GRAVE              :: SCANCODE_GRAVE;

    SDL_SCANCODE_COMMA              :: SCANCODE_COMMA;
    SDL_SCANCODE_PERIOD             :: SCANCODE_PERIOD;
    SDL_SCANCODE_SLASH              :: SCANCODE_SLASH;

    SDL_SCANCODE_CAPSLOCK           :: SCANCODE_CAPSLOCK;

    SDL_SCANCODE_F1                 :: SCANCODE_F1;
    SDL_SCANCODE_F2                 :: SCANCODE_F2;
    SDL_SCANCODE_F3                 :: SCANCODE_F3;
    SDL_SCANCODE_F4                 :: SCANCODE_F4;
    SDL_SCANCODE_F5                 :: SCANCODE_F5;
    SDL_SCANCODE_F6                 :: SCANCODE_F6;
    SDL_SCANCODE_F7                 :: SCANCODE_F7;
    SDL_SCANCODE_F8                 :: SCANCODE_F8;
    SDL_SCANCODE_F9                 :: SCANCODE_F9;
    SDL_SCANCODE_F10                :: SCANCODE_F10;
    SDL_SCANCODE_F11                :: SCANCODE_F11;
    SDL_SCANCODE_F12                :: SCANCODE_F12;

    SDL_SCANCODE_PRINTSCREEN        :: SCANCODE_PRINTSCREEN;
    SDL_SCANCODE_SCROLLLOCK         :: SCANCODE_SCROLLLOCK;
    SDL_SCANCODE_PAUSE              :: SCANCODE_PAUSE;
    SDL_SCANCODE_INSERT             :: SCANCODE_INSERT;

    SDL_SCANCODE_HOME               :: SCANCODE_HOME;
    SDL_SCANCODE_PAGEUP             :: SCANCODE_PAGEUP;
    SDL_SCANCODE_DELETE             :: SCANCODE_DELETE;
    SDL_SCANCODE_END                :: SCANCODE_END;
    SDL_SCANCODE_PAGEDOWN           :: SCANCODE_PAGEDOWN;
    SDL_SCANCODE_RIGHT              :: SCANCODE_RIGHT;
    SDL_SCANCODE_LEFT               :: SCANCODE_LEFT;
    SDL_SCANCODE_DOWN               :: SCANCODE_DOWN;
    SDL_SCANCODE_UP                 :: SCANCODE_UP;

    SDL_SCANCODE_NUMLOCKCLEAR       :: SCANCODE_NUMLOCKCLEAR;

    SDL_SCANCODE_KP_DIVIDE          :: SCANCODE_KP_DIVIDE;
    SDL_SCANCODE_KP_MULTIPLY        :: SCANCODE_KP_MULTIPLY;
    SDL_SCANCODE_KP_MINUS           :: SCANCODE_KP_MINUS;
    SDL_SCANCODE_KP_PLUS            :: SCANCODE_KP_PLUS;
    SDL_SCANCODE_KP_ENTER           :: SCANCODE_KP_ENTER;
    SDL_SCANCODE_KP_1               :: SCANCODE_KP_1;
    SDL_SCANCODE_KP_2               :: SCANCODE_KP_2;
    SDL_SCANCODE_KP_3               :: SCANCODE_KP_3;
    SDL_SCANCODE_KP_4               :: SCANCODE_KP_4;
    SDL_SCANCODE_KP_5               :: SCANCODE_KP_5;
    SDL_SCANCODE_KP_6               :: SCANCODE_KP_6;
    SDL_SCANCODE_KP_7               :: SCANCODE_KP_7;
    SDL_SCANCODE_KP_8               :: SCANCODE_KP_8;
    SDL_SCANCODE_KP_9               :: SCANCODE_KP_9;
    SDL_SCANCODE_KP_0               :: SCANCODE_KP_0;
    SDL_SCANCODE_KP_PERIOD          :: SCANCODE_KP_PERIOD;

    SDL_SCANCODE_NONUSBACKSLASH     :: SCANCODE_NONUSBACKSLASH;

    SDL_SCANCODE_APPLICATION        :: SCANCODE_APPLICATION;
    SDL_SCANCODE_POWER              :: SCANCODE_POWER;

    SDL_SCANCODE_KP_EQUALS          :: SCANCODE_KP_EQUALS;
    SDL_SCANCODE_F13                :: SCANCODE_F13;
    SDL_SCANCODE_F14                :: SCANCODE_F14;
    SDL_SCANCODE_F15                :: SCANCODE_F15;
    SDL_SCANCODE_F16                :: SCANCODE_F16;
    SDL_SCANCODE_F17                :: SCANCODE_F17;
    SDL_SCANCODE_F18                :: SCANCODE_F18;
    SDL_SCANCODE_F19                :: SCANCODE_F19;
    SDL_SCANCODE_F20                :: SCANCODE_F20;
    SDL_SCANCODE_F21                :: SCANCODE_F21;
    SDL_SCANCODE_F22                :: SCANCODE_F22;
    SDL_SCANCODE_F23                :: SCANCODE_F23;
    SDL_SCANCODE_F24                :: SCANCODE_F24;
    SDL_SCANCODE_EXECUTE            :: SCANCODE_EXECUTE;
    SDL_SCANCODE_HELP               :: SCANCODE_HELP;
    SDL_SCANCODE_MENU               :: SCANCODE_MENU;
    SDL_SCANCODE_SELECT             :: SCANCODE_SELECT;
    SDL_SCANCODE_STOP               :: SCANCODE_STOP;
    SDL_SCANCODE_AGAIN              :: SCANCODE_AGAIN;
    SDL_SCANCODE_UNDO               :: SCANCODE_UNDO;
    SDL_SCANCODE_CUT                :: SCANCODE_CUT;
    SDL_SCANCODE_COPY               :: SCANCODE_COPY;
    SDL_SCANCODE_PASTE              :: SCANCODE_PASTE;
    SDL_SCANCODE_FIND               :: SCANCODE_FIND;
    SDL_SCANCODE_MUTE               :: SCANCODE_MUTE;
    SDL_SCANCODE_VOLUMEUP           :: SCANCODE_VOLUMEUP;
    SDL_SCANCODE_VOLUMEDOWN         :: SCANCODE_VOLUMEDOWN;

    SDL_SCANCODE_KP_COMMA           :: SCANCODE_KP_COMMA;
    SDL_SCANCODE_KP_EQUALSAS400     :: SCANCODE_KP_EQUALSAS400;

    SDL_SCANCODE_INTERNATIONAL1     :: SCANCODE_INTERNATIONAL1;

    SDL_SCANCODE_INTERNATIONAL2     :: SCANCODE_INTERNATIONAL2;
    SDL_SCANCODE_INTERNATIONAL3     :: SCANCODE_INTERNATIONAL3;
    SDL_SCANCODE_INTERNATIONAL4     :: SCANCODE_INTERNATIONAL4;
    SDL_SCANCODE_INTERNATIONAL5     :: SCANCODE_INTERNATIONAL5;
    SDL_SCANCODE_INTERNATIONAL6     :: SCANCODE_INTERNATIONAL6;
    SDL_SCANCODE_INTERNATIONAL7     :: SCANCODE_INTERNATIONAL7;
    SDL_SCANCODE_INTERNATIONAL8     :: SCANCODE_INTERNATIONAL8;
    SDL_SCANCODE_INTERNATIONAL9     :: SCANCODE_INTERNATIONAL9;
    SDL_SCANCODE_LANG1              :: SCANCODE_LANG1;
    SDL_SCANCODE_LANG2              :: SCANCODE_LANG2;
    SDL_SCANCODE_LANG3              :: SCANCODE_LANG3;
    SDL_SCANCODE_LANG4              :: SCANCODE_LANG4;
    SDL_SCANCODE_LANG5              :: SCANCODE_LANG5;
    SDL_SCANCODE_LANG6              :: SCANCODE_LANG6;
    SDL_SCANCODE_LANG7              :: SCANCODE_LANG7;
    SDL_SCANCODE_LANG8              :: SCANCODE_LANG8;
    SDL_SCANCODE_LANG9              :: SCANCODE_LANG9;

    SDL_SCANCODE_ALTERASE           :: SCANCODE_ALTERASE;
    SDL_SCANCODE_SYSREQ             :: SCANCODE_SYSREQ;
    SDL_SCANCODE_CANCEL             :: SCANCODE_CANCEL;
    SDL_SCANCODE_CLEAR              :: SCANCODE_CLEAR;
    SDL_SCANCODE_PRIOR              :: SCANCODE_PRIOR;
    SDL_SCANCODE_RETURN2            :: SCANCODE_RETURN2;
    SDL_SCANCODE_SEPARATOR          :: SCANCODE_SEPARATOR;
    SDL_SCANCODE_OUT                :: SCANCODE_OUT;
    SDL_SCANCODE_OPER               :: SCANCODE_OPER;
    SDL_SCANCODE_CLEARAGAIN         :: SCANCODE_CLEARAGAIN;
    SDL_SCANCODE_CRSEL              :: SCANCODE_CRSEL;
    SDL_SCANCODE_EXSEL              :: SCANCODE_EXSEL;

    SDL_SCANCODE_KP_00              :: SCANCODE_KP_00;
    SDL_SCANCODE_KP_000             :: SCANCODE_KP_000;
    SDL_SCANCODE_THOUSANDSSEPARATOR :: SCANCODE_THOUSANDSSEPARATOR;
    SDL_SCANCODE_DECIMALSEPARATOR   :: SCANCODE_DECIMALSEPARATOR;
    SDL_SCANCODE_CURRENCYUNIT       :: SCANCODE_CURRENCYUNIT;
    SDL_SCANCODE_CURRENCYSUBUNIT    :: SCANCODE_CURRENCYSUBUNIT;
    SDL_SCANCODE_KP_LEFTPAREN       :: SCANCODE_KP_LEFTPAREN;
    SDL_SCANCODE_KP_RIGHTPAREN      :: SCANCODE_KP_RIGHTPAREN;
    SDL_SCANCODE_KP_LEFTBRACE       :: SCANCODE_KP_LEFTBRACE;
    SDL_SCANCODE_KP_RIGHTBRACE      :: SCANCODE_KP_RIGHTBRACE;
    SDL_SCANCODE_KP_TAB             :: SCANCODE_KP_TAB;
    SDL_SCANCODE_KP_BACKSPACE       :: SCANCODE_KP_BACKSPACE;
    SDL_SCANCODE_KP_A               :: SCANCODE_KP_A;
    SDL_SCANCODE_KP_B               :: SCANCODE_KP_B;
    SDL_SCANCODE_KP_C               :: SCANCODE_KP_C;
    SDL_SCANCODE_KP_D               :: SCANCODE_KP_D;
    SDL_SCANCODE_KP_E               :: SCANCODE_KP_E;
    SDL_SCANCODE_KP_F               :: SCANCODE_KP_F;
    SDL_SCANCODE_KP_XOR             :: SCANCODE_KP_XOR;
    SDL_SCANCODE_KP_POWER           :: SCANCODE_KP_POWER;
    SDL_SCANCODE_KP_PERCENT         :: SCANCODE_KP_PERCENT;
    SDL_SCANCODE_KP_LESS            :: SCANCODE_KP_LESS;
    SDL_SCANCODE_KP_GREATER         :: SCANCODE_KP_GREATER;
    SDL_SCANCODE_KP_AMPERSAND       :: SCANCODE_KP_AMPERSAND;
    SDL_SCANCODE_KP_DBLAMPERSAND    :: SCANCODE_KP_DBLAMPERSAND;
    SDL_SCANCODE_KP_VERTICALBAR     :: SCANCODE_KP_VERTICALBAR;
    SDL_SCANCODE_KP_DBLVERTICALBAR  :: SCANCODE_KP_DBLVERTICALBAR;
    SDL_SCANCODE_KP_COLON           :: SCANCODE_KP_COLON;
    SDL_SCANCODE_KP_HASH            :: SCANCODE_KP_HASH;
    SDL_SCANCODE_KP_SPACE           :: SCANCODE_KP_SPACE;
    SDL_SCANCODE_KP_AT              :: SCANCODE_KP_AT;
    SDL_SCANCODE_KP_EXCLAM          :: SCANCODE_KP_EXCLAM;
    SDL_SCANCODE_KP_MEMSTORE        :: SCANCODE_KP_MEMSTORE;
    SDL_SCANCODE_KP_MEMRECALL       :: SCANCODE_KP_MEMRECALL;
    SDL_SCANCODE_KP_MEMCLEAR        :: SCANCODE_KP_MEMCLEAR;
    SDL_SCANCODE_KP_MEMADD          :: SCANCODE_KP_MEMADD;
    SDL_SCANCODE_KP_MEMSUBTRACT     :: SCANCODE_KP_MEMSUBTRACT;
    SDL_SCANCODE_KP_MEMMULTIPLY     :: SCANCODE_KP_MEMMULTIPLY;
    SDL_SCANCODE_KP_MEMDIVIDE       :: SCANCODE_KP_MEMDIVIDE;
    SDL_SCANCODE_KP_PLUSMINUS       :: SCANCODE_KP_PLUSMINUS;
    SDL_SCANCODE_KP_CLEAR           :: SCANCODE_KP_CLEAR;
    SDL_SCANCODE_KP_CLEARENTRY      :: SCANCODE_KP_CLEARENTRY;
    SDL_SCANCODE_KP_BINARY          :: SCANCODE_KP_BINARY;
    SDL_SCANCODE_KP_OCTAL           :: SCANCODE_KP_OCTAL;
    SDL_SCANCODE_KP_DECIMAL         :: SCANCODE_KP_DECIMAL;
    SDL_SCANCODE_KP_HEXADECIMAL     :: SCANCODE_KP_HEXADECIMAL;

    SDL_SCANCODE_LCTRL              :: SCANCODE_LCTRL;
    SDL_SCANCODE_LSHIFT             :: SCANCODE_LSHIFT;
    SDL_SCANCODE_LALT               :: SCANCODE_LALT;
    SDL_SCANCODE_LGUI               :: SCANCODE_LGUI;
    SDL_SCANCODE_RCTRL              :: SCANCODE_RCTRL;
    SDL_SCANCODE_RSHIFT             :: SCANCODE_RSHIFT;
    SDL_SCANCODE_RALT               :: SCANCODE_RALT;
    SDL_SCANCODE_RGUI               :: SCANCODE_RGUI;

    SDL_SCANCODE_MODE               :: SCANCODE_MODE;

    SDL_SCANCODE_AUDIONEXT          :: SCANCODE_AUDIONEXT;
    SDL_SCANCODE_AUDIOPREV          :: SCANCODE_AUDIOPREV;
    SDL_SCANCODE_AUDIOSTOP          :: SCANCODE_AUDIOSTOP;
    SDL_SCANCODE_AUDIOPLAY          :: SCANCODE_AUDIOPLAY;
    SDL_SCANCODE_AUDIOMUTE          :: SCANCODE_AUDIOMUTE;
    SDL_SCANCODE_MEDIASELECT        :: SCANCODE_MEDIASELECT;
    SDL_SCANCODE_WWW                :: SCANCODE_WWW;
    SDL_SCANCODE_MAIL               :: SCANCODE_MAIL;
    SDL_SCANCODE_CALCULATOR         :: SCANCODE_CALCULATOR;
    SDL_SCANCODE_COMPUTER           :: SCANCODE_COMPUTER;
    SDL_SCANCODE_AC_SEARCH          :: SCANCODE_AC_SEARCH;
    SDL_SCANCODE_AC_HOME            :: SCANCODE_AC_HOME;
    SDL_SCANCODE_AC_BACK            :: SCANCODE_AC_BACK;
    SDL_SCANCODE_AC_FORWARD         :: SCANCODE_AC_FORWARD;
    SDL_SCANCODE_AC_STOP            :: SCANCODE_AC_STOP;
    SDL_SCANCODE_AC_REFRESH         :: SCANCODE_AC_REFRESH;
    SDL_SCANCODE_AC_BOOKMARKS       :: SCANCODE_AC_BOOKMARKS;

    SDL_SCANCODE_BRIGHTNESSDOWN     :: SCANCODE_BRIGHTNESSDOWN;
    SDL_SCANCODE_BRIGHTNESSUP       :: SCANCODE_BRIGHTNESSUP;
    SDL_SCANCODE_DISPLAYSWITCH      :: SCANCODE_DISPLAYSWITCH;

    SDL_SCANCODE_KBDILLUMTOGGLE     :: SCANCODE_KBDILLUMTOGGLE;
    SDL_SCANCODE_KBDILLUMDOWN       :: SCANCODE_KBDILLUMDOWN;
    SDL_SCANCODE_KBDILLUMUP         :: SCANCODE_KBDILLUMUP;
    SDL_SCANCODE_EJECT              :: SCANCODE_EJECT;
    SDL_SCANCODE_SLEEP              :: SCANCODE_SLEEP;

    SDL_SCANCODE_APP1               :: SCANCODE_APP1;
    SDL_SCANCODE_APP2               :: SCANCODE_APP2;

    SDL_SCANCODE_AUDIOREWIND        :: SCANCODE_AUDIOREWIND;
    SDL_SCANCODE_AUDIOFASTFORWARD   :: SCANCODE_AUDIOFASTFORWARD;

    SDL_SCANCODE_SOFTLEFT           :: SCANCODE_SOFTLEFT;

    SDL_SCANCODE_SOFTRIGHT          :: SCANCODE_SOFTRIGHT;

    SDL_SCANCODE_CALL               :: SCANCODE_CALL;
    SDL_SCANCODE_ENDCALL            :: SCANCODE_ENDCALL;

    SDL_NUM_SCANCODES               :: NUM_SCANCODES;
}

SDL_Keycode :: Sint32;

SDL_KeyCode :: enum u32 {
    UNKNOWN            :: 0;

    RETURN             :: 13;
    ESCAPE             :: 27;
    BACKSPACE          :: 8;
    TAB                :: 9;
    SPACE              :: 32;
    EXCLAIM            :: 33;
    QUOTEDBL           :: 34;
    HASH               :: 35;
    PERCENT            :: 37;
    DOLLAR             :: 36;
    AMPERSAND          :: 38;
    QUOTE              :: 39;
    LEFTPAREN          :: 40;
    RIGHTPAREN         :: 41;
    ASTERISK           :: 42;
    PLUS               :: 43;
    COMMA              :: 44;
    MINUS              :: 45;
    PERIOD             :: 46;
    SLASH              :: 47;
    _0                 :: 48;
    _1                 :: 49;
    _2                 :: 50;
    _3                 :: 51;
    _4                 :: 52;
    _5                 :: 53;
    _6                 :: 54;
    _7                 :: 55;
    _8                 :: 56;
    _9                 :: 57;
    COLON              :: 58;
    SEMICOLON          :: 59;
    LESS               :: 60;
    EQUALS             :: 61;
    GREATER            :: 62;
    QUESTION           :: 63;
    AT                 :: 64;

    LEFTBRACKET        :: 91;
    BACKSLASH          :: 92;
    RIGHTBRACKET       :: 93;
    CARET              :: 94;
    UNDERSCORE         :: 95;
    BACKQUOTE          :: 96;
    a                  :: 97;
    b                  :: 98;
    c                  :: 99;
    d                  :: 100;
    e                  :: 101;
    f                  :: 102;
    g                  :: 103;
    h                  :: 104;
    i                  :: 105;
    j                  :: 106;
    k                  :: 107;
    l                  :: 108;
    m                  :: 109;
    n                  :: 110;
    o                  :: 111;
    p                  :: 112;
    q                  :: 113;
    r                  :: 114;
    s                  :: 115;
    t                  :: 116;
    u                  :: 117;
    v                  :: 118;
    w                  :: 119;
    x                  :: 120;
    y                  :: 121;
    z                  :: 122;

    CAPSLOCK           :: 1073741881;

    F1                 :: 1073741882;
    F2                 :: 1073741883;
    F3                 :: 1073741884;
    F4                 :: 1073741885;
    F5                 :: 1073741886;
    F6                 :: 1073741887;
    F7                 :: 1073741888;
    F8                 :: 1073741889;
    F9                 :: 1073741890;
    F10                :: 1073741891;
    F11                :: 1073741892;
    F12                :: 1073741893;

    PRINTSCREEN        :: 1073741894;
    SCROLLLOCK         :: 1073741895;
    PAUSE              :: 1073741896;
    INSERT             :: 1073741897;
    HOME               :: 1073741898;
    PAGEUP             :: 1073741899;
    DELETE             :: 127;
    END                :: 1073741901;
    PAGEDOWN           :: 1073741902;
    RIGHT              :: 1073741903;
    LEFT               :: 1073741904;
    DOWN               :: 1073741905;
    UP                 :: 1073741906;

    NUMLOCKCLEAR       :: 1073741907;
    KP_DIVIDE          :: 1073741908;
    KP_MULTIPLY        :: 1073741909;
    KP_MINUS           :: 1073741910;
    KP_PLUS            :: 1073741911;
    KP_ENTER           :: 1073741912;
    KP_1               :: 1073741913;
    KP_2               :: 1073741914;
    KP_3               :: 1073741915;
    KP_4               :: 1073741916;
    KP_5               :: 1073741917;
    KP_6               :: 1073741918;
    KP_7               :: 1073741919;
    KP_8               :: 1073741920;
    KP_9               :: 1073741921;
    KP_0               :: 1073741922;
    KP_PERIOD          :: 1073741923;

    APPLICATION        :: 1073741925;
    POWER              :: 1073741926;
    KP_EQUALS          :: 1073741927;
    F13                :: 1073741928;
    F14                :: 1073741929;
    F15                :: 1073741930;
    F16                :: 1073741931;
    F17                :: 1073741932;
    F18                :: 1073741933;
    F19                :: 1073741934;
    F20                :: 1073741935;
    F21                :: 1073741936;
    F22                :: 1073741937;
    F23                :: 1073741938;
    F24                :: 1073741939;
    EXECUTE            :: 1073741940;
    HELP               :: 1073741941;
    MENU               :: 1073741942;
    SELECT             :: 1073741943;
    STOP               :: 1073741944;
    AGAIN              :: 1073741945;
    UNDO               :: 1073741946;
    CUT                :: 1073741947;
    COPY               :: 1073741948;
    PASTE              :: 1073741949;
    FIND               :: 1073741950;
    MUTE               :: 1073741951;
    VOLUMEUP           :: 1073741952;
    VOLUMEDOWN         :: 1073741953;
    KP_COMMA           :: 1073741957;
    KP_EQUALSAS400     :: 1073741958;

    ALTERASE           :: 1073741977;
    SYSREQ             :: 1073741978;
    CANCEL             :: 1073741979;
    CLEAR              :: 1073741980;
    PRIOR              :: 1073741981;
    RETURN2            :: 1073741982;
    SEPARATOR          :: 1073741983;
    OUT                :: 1073741984;
    OPER               :: 1073741985;
    CLEARAGAIN         :: 1073741986;
    CRSEL              :: 1073741987;
    EXSEL              :: 1073741988;

    KP_00              :: 1073742000;
    KP_000             :: 1073742001;
    THOUSANDSSEPARATOR :: 1073742002;
    DECIMALSEPARATOR   :: 1073742003;
    CURRENCYUNIT       :: 1073742004;
    CURRENCYSUBUNIT    :: 1073742005;
    KP_LEFTPAREN       :: 1073742006;
    KP_RIGHTPAREN      :: 1073742007;
    KP_LEFTBRACE       :: 1073742008;
    KP_RIGHTBRACE      :: 1073742009;
    KP_TAB             :: 1073742010;
    KP_BACKSPACE       :: 1073742011;
    KP_A               :: 1073742012;
    KP_B               :: 1073742013;
    KP_C               :: 1073742014;
    KP_D               :: 1073742015;
    KP_E               :: 1073742016;
    KP_F               :: 1073742017;
    KP_XOR             :: 1073742018;
    KP_POWER           :: 1073742019;
    KP_PERCENT         :: 1073742020;
    KP_LESS            :: 1073742021;
    KP_GREATER         :: 1073742022;
    KP_AMPERSAND       :: 1073742023;
    KP_DBLAMPERSAND    :: 1073742024;
    KP_VERTICALBAR     :: 1073742025;
    KP_DBLVERTICALBAR  :: 1073742026;
    KP_COLON           :: 1073742027;
    KP_HASH            :: 1073742028;
    KP_SPACE           :: 1073742029;
    KP_AT              :: 1073742030;
    KP_EXCLAM          :: 1073742031;
    KP_MEMSTORE        :: 1073742032;
    KP_MEMRECALL       :: 1073742033;
    KP_MEMCLEAR        :: 1073742034;
    KP_MEMADD          :: 1073742035;
    KP_MEMSUBTRACT     :: 1073742036;
    KP_MEMMULTIPLY     :: 1073742037;
    KP_MEMDIVIDE       :: 1073742038;
    KP_PLUSMINUS       :: 1073742039;
    KP_CLEAR           :: 1073742040;
    KP_CLEARENTRY      :: 1073742041;
    KP_BINARY          :: 1073742042;
    KP_OCTAL           :: 1073742043;
    KP_DECIMAL         :: 1073742044;
    KP_HEXADECIMAL     :: 1073742045;

    LCTRL              :: 1073742048;
    LSHIFT             :: 1073742049;
    LALT               :: 1073742050;
    LGUI               :: 1073742051;
    RCTRL              :: 1073742052;
    RSHIFT             :: 1073742053;
    RALT               :: 1073742054;
    RGUI               :: 1073742055;

    MODE               :: 1073742081;

    AUDIONEXT          :: 1073742082;
    AUDIOPREV          :: 1073742083;
    AUDIOSTOP          :: 1073742084;
    AUDIOPLAY          :: 1073742085;
    AUDIOMUTE          :: 1073742086;
    MEDIASELECT        :: 1073742087;
    WWW                :: 1073742088;
    MAIL               :: 1073742089;
    CALCULATOR         :: 1073742090;
    COMPUTER           :: 1073742091;
    AC_SEARCH          :: 1073742092;
    AC_HOME            :: 1073742093;
    AC_BACK            :: 1073742094;
    AC_FORWARD         :: 1073742095;
    AC_STOP            :: 1073742096;
    AC_REFRESH         :: 1073742097;
    AC_BOOKMARKS       :: 1073742098;

    BRIGHTNESSDOWN     :: 1073742099;
    BRIGHTNESSUP       :: 1073742100;
    DISPLAYSWITCH      :: 1073742101;
    KBDILLUMTOGGLE     :: 1073742102;
    KBDILLUMDOWN       :: 1073742103;
    KBDILLUMUP         :: 1073742104;
    EJECT              :: 1073742105;
    SLEEP              :: 1073742106;
    APP1               :: 1073742107;
    APP2               :: 1073742108;

    AUDIOREWIND        :: 1073742109;
    AUDIOFASTFORWARD   :: 1073742110;

    SOFTLEFT           :: 1073742111;
    SOFTRIGHT          :: 1073742112;
    CALL               :: 1073742113;
    ENDCALL            :: 1073742114;

    SDLK_UNKNOWN            :: UNKNOWN;

    SDLK_RETURN             :: RETURN;
    SDLK_ESCAPE             :: ESCAPE;
    SDLK_BACKSPACE          :: BACKSPACE;
    SDLK_TAB                :: TAB;
    SDLK_SPACE              :: SPACE;
    SDLK_EXCLAIM            :: EXCLAIM;
    SDLK_QUOTEDBL           :: QUOTEDBL;
    SDLK_HASH               :: HASH;
    SDLK_PERCENT            :: PERCENT;
    SDLK_DOLLAR             :: DOLLAR;
    SDLK_AMPERSAND          :: AMPERSAND;
    SDLK_QUOTE              :: QUOTE;
    SDLK_LEFTPAREN          :: LEFTPAREN;
    SDLK_RIGHTPAREN         :: RIGHTPAREN;
    SDLK_ASTERISK           :: ASTERISK;
    SDLK_PLUS               :: PLUS;
    SDLK_COMMA              :: COMMA;
    SDLK_MINUS              :: MINUS;
    SDLK_PERIOD             :: PERIOD;
    SDLK_SLASH              :: SLASH;
    SDLK_0                  :: _0;
    SDLK_1                  :: _1;
    SDLK_2                  :: _2;
    SDLK_3                  :: _3;
    SDLK_4                  :: _4;
    SDLK_5                  :: _5;
    SDLK_6                  :: _6;
    SDLK_7                  :: _7;
    SDLK_8                  :: _8;
    SDLK_9                  :: _9;
    SDLK_COLON              :: COLON;
    SDLK_SEMICOLON          :: SEMICOLON;
    SDLK_LESS               :: LESS;
    SDLK_EQUALS             :: EQUALS;
    SDLK_GREATER            :: GREATER;
    SDLK_QUESTION           :: QUESTION;
    SDLK_AT                 :: AT;

    SDLK_LEFTBRACKET        :: LEFTBRACKET;
    SDLK_BACKSLASH          :: BACKSLASH;
    SDLK_RIGHTBRACKET       :: RIGHTBRACKET;
    SDLK_CARET              :: CARET;
    SDLK_UNDERSCORE         :: UNDERSCORE;
    SDLK_BACKQUOTE          :: BACKQUOTE;
    SDLK_a                  :: a;
    SDLK_b                  :: b;
    SDLK_c                  :: c;
    SDLK_d                  :: d;
    SDLK_e                  :: e;
    SDLK_f                  :: f;
    SDLK_g                  :: g;
    SDLK_h                  :: h;
    SDLK_i                  :: i;
    SDLK_j                  :: j;
    SDLK_k                  :: k;
    SDLK_l                  :: l;
    SDLK_m                  :: m;
    SDLK_n                  :: n;
    SDLK_o                  :: o;
    SDLK_p                  :: p;
    SDLK_q                  :: q;
    SDLK_r                  :: r;
    SDLK_s                  :: s;
    SDLK_t                  :: t;
    SDLK_u                  :: u;
    SDLK_v                  :: v;
    SDLK_w                  :: w;
    SDLK_x                  :: x;
    SDLK_y                  :: y;
    SDLK_z                  :: z;

    SDLK_CAPSLOCK           :: CAPSLOCK;

    SDLK_F1                 :: F1;
    SDLK_F2                 :: F2;
    SDLK_F3                 :: F3;
    SDLK_F4                 :: F4;
    SDLK_F5                 :: F5;
    SDLK_F6                 :: F6;
    SDLK_F7                 :: F7;
    SDLK_F8                 :: F8;
    SDLK_F9                 :: F9;
    SDLK_F10                :: F10;
    SDLK_F11                :: F11;
    SDLK_F12                :: F12;

    SDLK_PRINTSCREEN        :: PRINTSCREEN;
    SDLK_SCROLLLOCK         :: SCROLLLOCK;
    SDLK_PAUSE              :: PAUSE;
    SDLK_INSERT             :: INSERT;
    SDLK_HOME               :: HOME;
    SDLK_PAGEUP             :: PAGEUP;
    SDLK_DELETE             :: DELETE;
    SDLK_END                :: END;
    SDLK_PAGEDOWN           :: PAGEDOWN;
    SDLK_RIGHT              :: RIGHT;
    SDLK_LEFT               :: LEFT;
    SDLK_DOWN               :: DOWN;
    SDLK_UP                 :: UP;

    SDLK_NUMLOCKCLEAR       :: NUMLOCKCLEAR;
    SDLK_KP_DIVIDE          :: KP_DIVIDE;
    SDLK_KP_MULTIPLY        :: KP_MULTIPLY;
    SDLK_KP_MINUS           :: KP_MINUS;
    SDLK_KP_PLUS            :: KP_PLUS;
    SDLK_KP_ENTER           :: KP_ENTER;
    SDLK_KP_1               :: KP_1;
    SDLK_KP_2               :: KP_2;
    SDLK_KP_3               :: KP_3;
    SDLK_KP_4               :: KP_4;
    SDLK_KP_5               :: KP_5;
    SDLK_KP_6               :: KP_6;
    SDLK_KP_7               :: KP_7;
    SDLK_KP_8               :: KP_8;
    SDLK_KP_9               :: KP_9;
    SDLK_KP_0               :: KP_0;
    SDLK_KP_PERIOD          :: KP_PERIOD;

    SDLK_APPLICATION        :: APPLICATION;
    SDLK_POWER              :: POWER;
    SDLK_KP_EQUALS          :: KP_EQUALS;
    SDLK_F13                :: F13;
    SDLK_F14                :: F14;
    SDLK_F15                :: F15;
    SDLK_F16                :: F16;
    SDLK_F17                :: F17;
    SDLK_F18                :: F18;
    SDLK_F19                :: F19;
    SDLK_F20                :: F20;
    SDLK_F21                :: F21;
    SDLK_F22                :: F22;
    SDLK_F23                :: F23;
    SDLK_F24                :: F24;
    SDLK_EXECUTE            :: EXECUTE;
    SDLK_HELP               :: HELP;
    SDLK_MENU               :: MENU;
    SDLK_SELECT             :: SELECT;
    SDLK_STOP               :: STOP;
    SDLK_AGAIN              :: AGAIN;
    SDLK_UNDO               :: UNDO;
    SDLK_CUT                :: CUT;
    SDLK_COPY               :: COPY;
    SDLK_PASTE              :: PASTE;
    SDLK_FIND               :: FIND;
    SDLK_MUTE               :: MUTE;
    SDLK_VOLUMEUP           :: VOLUMEUP;
    SDLK_VOLUMEDOWN         :: VOLUMEDOWN;
    SDLK_KP_COMMA           :: KP_COMMA;
    SDLK_KP_EQUALSAS400     :: KP_EQUALSAS400;

    SDLK_ALTERASE           :: ALTERASE;
    SDLK_SYSREQ             :: SYSREQ;
    SDLK_CANCEL             :: CANCEL;
    SDLK_CLEAR              :: CLEAR;
    SDLK_PRIOR              :: PRIOR;
    SDLK_RETURN2            :: RETURN2;
    SDLK_SEPARATOR          :: SEPARATOR;
    SDLK_OUT                :: OUT;
    SDLK_OPER               :: OPER;
    SDLK_CLEARAGAIN         :: CLEARAGAIN;
    SDLK_CRSEL              :: CRSEL;
    SDLK_EXSEL              :: EXSEL;

    SDLK_KP_00              :: KP_00;
    SDLK_KP_000             :: KP_000;
    SDLK_THOUSANDSSEPARATOR :: THOUSANDSSEPARATOR;
    SDLK_DECIMALSEPARATOR   :: DECIMALSEPARATOR;
    SDLK_CURRENCYUNIT       :: CURRENCYUNIT;
    SDLK_CURRENCYSUBUNIT    :: CURRENCYSUBUNIT;
    SDLK_KP_LEFTPAREN       :: KP_LEFTPAREN;
    SDLK_KP_RIGHTPAREN      :: KP_RIGHTPAREN;
    SDLK_KP_LEFTBRACE       :: KP_LEFTBRACE;
    SDLK_KP_RIGHTBRACE      :: KP_RIGHTBRACE;
    SDLK_KP_TAB             :: KP_TAB;
    SDLK_KP_BACKSPACE       :: KP_BACKSPACE;
    SDLK_KP_A               :: KP_A;
    SDLK_KP_B               :: KP_B;
    SDLK_KP_C               :: KP_C;
    SDLK_KP_D               :: KP_D;
    SDLK_KP_E               :: KP_E;
    SDLK_KP_F               :: KP_F;
    SDLK_KP_XOR             :: KP_XOR;
    SDLK_KP_POWER           :: KP_POWER;
    SDLK_KP_PERCENT         :: KP_PERCENT;
    SDLK_KP_LESS            :: KP_LESS;
    SDLK_KP_GREATER         :: KP_GREATER;
    SDLK_KP_AMPERSAND       :: KP_AMPERSAND;
    SDLK_KP_DBLAMPERSAND    :: KP_DBLAMPERSAND;
    SDLK_KP_VERTICALBAR     :: KP_VERTICALBAR;
    SDLK_KP_DBLVERTICALBAR  :: KP_DBLVERTICALBAR;
    SDLK_KP_COLON           :: KP_COLON;
    SDLK_KP_HASH            :: KP_HASH;
    SDLK_KP_SPACE           :: KP_SPACE;
    SDLK_KP_AT              :: KP_AT;
    SDLK_KP_EXCLAM          :: KP_EXCLAM;
    SDLK_KP_MEMSTORE        :: KP_MEMSTORE;
    SDLK_KP_MEMRECALL       :: KP_MEMRECALL;
    SDLK_KP_MEMCLEAR        :: KP_MEMCLEAR;
    SDLK_KP_MEMADD          :: KP_MEMADD;
    SDLK_KP_MEMSUBTRACT     :: KP_MEMSUBTRACT;
    SDLK_KP_MEMMULTIPLY     :: KP_MEMMULTIPLY;
    SDLK_KP_MEMDIVIDE       :: KP_MEMDIVIDE;
    SDLK_KP_PLUSMINUS       :: KP_PLUSMINUS;
    SDLK_KP_CLEAR           :: KP_CLEAR;
    SDLK_KP_CLEARENTRY      :: KP_CLEARENTRY;
    SDLK_KP_BINARY          :: KP_BINARY;
    SDLK_KP_OCTAL           :: KP_OCTAL;
    SDLK_KP_DECIMAL         :: KP_DECIMAL;
    SDLK_KP_HEXADECIMAL     :: KP_HEXADECIMAL;

    SDLK_LCTRL              :: LCTRL;
    SDLK_LSHIFT             :: LSHIFT;
    SDLK_LALT               :: LALT;
    SDLK_LGUI               :: LGUI;
    SDLK_RCTRL              :: RCTRL;
    SDLK_RSHIFT             :: RSHIFT;
    SDLK_RALT               :: RALT;
    SDLK_RGUI               :: RGUI;

    SDLK_MODE               :: MODE;

    SDLK_AUDIONEXT          :: AUDIONEXT;
    SDLK_AUDIOPREV          :: AUDIOPREV;
    SDLK_AUDIOSTOP          :: AUDIOSTOP;
    SDLK_AUDIOPLAY          :: AUDIOPLAY;
    SDLK_AUDIOMUTE          :: AUDIOMUTE;
    SDLK_MEDIASELECT        :: MEDIASELECT;
    SDLK_WWW                :: WWW;
    SDLK_MAIL               :: MAIL;
    SDLK_CALCULATOR         :: CALCULATOR;
    SDLK_COMPUTER           :: COMPUTER;
    SDLK_AC_SEARCH          :: AC_SEARCH;
    SDLK_AC_HOME            :: AC_HOME;
    SDLK_AC_BACK            :: AC_BACK;
    SDLK_AC_FORWARD         :: AC_FORWARD;
    SDLK_AC_STOP            :: AC_STOP;
    SDLK_AC_REFRESH         :: AC_REFRESH;
    SDLK_AC_BOOKMARKS       :: AC_BOOKMARKS;

    SDLK_BRIGHTNESSDOWN     :: BRIGHTNESSDOWN;
    SDLK_BRIGHTNESSUP       :: BRIGHTNESSUP;
    SDLK_DISPLAYSWITCH      :: DISPLAYSWITCH;
    SDLK_KBDILLUMTOGGLE     :: KBDILLUMTOGGLE;
    SDLK_KBDILLUMDOWN       :: KBDILLUMDOWN;
    SDLK_KBDILLUMUP         :: KBDILLUMUP;
    SDLK_EJECT              :: EJECT;
    SDLK_SLEEP              :: SLEEP;
    SDLK_APP1               :: APP1;
    SDLK_APP2               :: APP2;

    SDLK_AUDIOREWIND        :: AUDIOREWIND;
    SDLK_AUDIOFASTFORWARD   :: AUDIOFASTFORWARD;

    SDLK_SOFTLEFT           :: SOFTLEFT;
    SDLK_SOFTRIGHT          :: SOFTRIGHT;
    SDLK_CALL               :: CALL;
    SDLK_ENDCALL            :: ENDCALL;
}

SDL_Keymod :: enum u32 {
    NONE     :: 0;
    LSHIFT   :: 1;
    RSHIFT   :: 2;
    LCTRL    :: 64;
    RCTRL    :: 128;
    LALT     :: 256;
    RALT     :: 512;
    LGUI     :: 1024;
    RGUI     :: 2048;
    NUM      :: 4096;
    CAPS     :: 8192;
    MODE     :: 16384;
    SCROLL   :: 32768;

    CTRL     :: 192;
    SHIFT    :: 3;
    ALT      :: 768;
    GUI      :: 3072;

    RESERVED :: 32768;

    KMOD_NONE     :: NONE;
    KMOD_LSHIFT   :: LSHIFT;
    KMOD_RSHIFT   :: RSHIFT;
    KMOD_LCTRL    :: LCTRL;
    KMOD_RCTRL    :: RCTRL;
    KMOD_LALT     :: LALT;
    KMOD_RALT     :: RALT;
    KMOD_LGUI     :: LGUI;
    KMOD_RGUI     :: RGUI;
    KMOD_NUM      :: NUM;
    KMOD_CAPS     :: CAPS;
    KMOD_MODE     :: MODE;
    KMOD_SCROLL   :: SCROLL;

    KMOD_CTRL     :: CTRL;
    KMOD_SHIFT    :: SHIFT;
    KMOD_ALT      :: ALT;
    KMOD_GUI      :: GUI;

    KMOD_RESERVED :: RESERVED;
}

SDL_Keysym :: struct {
    scancode: SDL_Scancode #align 4;
    sym:      SDL_Keycode #align 4;
    mod:      Uint16 #align 2;
    unused:   Uint32 #align 4;
}

SDL_GetKeyboardFocus :: () -> *SDL_Window #foreign libSDL2;

SDL_GetKeyboardState :: (numkeys: *s32) -> *Uint8 #foreign libSDL2;

SDL_ResetKeyboard :: () #foreign libSDL2;

SDL_GetModState :: () -> SDL_Keymod #foreign libSDL2;

SDL_SetModState :: (modstate: SDL_Keymod) #foreign libSDL2;

SDL_GetKeyFromScancode :: (scancode: SDL_Scancode) -> SDL_Keycode #foreign libSDL2;

SDL_GetScancodeFromKey :: (key: SDL_Keycode) -> SDL_Scancode #foreign libSDL2;

SDL_GetScancodeName :: (scancode: SDL_Scancode) -> *s8 #foreign libSDL2;

SDL_GetScancodeFromName :: (name: *s8) -> SDL_Scancode #foreign libSDL2;

SDL_GetKeyName :: (key: SDL_Keycode) -> *s8 #foreign libSDL2;

SDL_GetKeyFromName :: (name: *s8) -> SDL_Keycode #foreign libSDL2;

SDL_StartTextInput :: () #foreign libSDL2;

SDL_IsTextInputActive :: () -> SDL_bool #foreign libSDL2;

SDL_StopTextInput :: () #foreign libSDL2;

SDL_ClearComposition :: () #foreign libSDL2;

SDL_IsTextInputShown :: () -> SDL_bool #foreign libSDL2;

SDL_SetTextInputRect :: (rect: *SDL_Rect) #foreign libSDL2;

SDL_HasScreenKeyboardSupport :: () -> SDL_bool #foreign libSDL2;

SDL_IsScreenKeyboardShown :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

SDL_Cursor :: struct {}

SDL_SystemCursor :: enum u32 {
    SYSTEM_CURSOR_ARROW     :: 0;
    SYSTEM_CURSOR_IBEAM     :: 1;
    SYSTEM_CURSOR_WAIT      :: 2;
    SYSTEM_CURSOR_CROSSHAIR :: 3;
    SYSTEM_CURSOR_WAITARROW :: 4;
    SYSTEM_CURSOR_SIZENWSE  :: 5;
    SYSTEM_CURSOR_SIZENESW  :: 6;
    SYSTEM_CURSOR_SIZEWE    :: 7;
    SYSTEM_CURSOR_SIZENS    :: 8;
    SYSTEM_CURSOR_SIZEALL   :: 9;
    SYSTEM_CURSOR_NO        :: 10;
    SYSTEM_CURSOR_HAND      :: 11;
    NUM_SYSTEM_CURSORS      :: 12;

    SDL_SYSTEM_CURSOR_ARROW     :: SYSTEM_CURSOR_ARROW;
    SDL_SYSTEM_CURSOR_IBEAM     :: SYSTEM_CURSOR_IBEAM;
    SDL_SYSTEM_CURSOR_WAIT      :: SYSTEM_CURSOR_WAIT;
    SDL_SYSTEM_CURSOR_CROSSHAIR :: SYSTEM_CURSOR_CROSSHAIR;
    SDL_SYSTEM_CURSOR_WAITARROW :: SYSTEM_CURSOR_WAITARROW;
    SDL_SYSTEM_CURSOR_SIZENWSE  :: SYSTEM_CURSOR_SIZENWSE;
    SDL_SYSTEM_CURSOR_SIZENESW  :: SYSTEM_CURSOR_SIZENESW;
    SDL_SYSTEM_CURSOR_SIZEWE    :: SYSTEM_CURSOR_SIZEWE;
    SDL_SYSTEM_CURSOR_SIZENS    :: SYSTEM_CURSOR_SIZENS;
    SDL_SYSTEM_CURSOR_SIZEALL   :: SYSTEM_CURSOR_SIZEALL;
    SDL_SYSTEM_CURSOR_NO        :: SYSTEM_CURSOR_NO;
    SDL_SYSTEM_CURSOR_HAND      :: SYSTEM_CURSOR_HAND;
    SDL_NUM_SYSTEM_CURSORS      :: NUM_SYSTEM_CURSORS;
}

SDL_MouseWheelDirection :: enum u32 {
    NORMAL  :: 0;
    FLIPPED :: 1;

    SDL_MOUSEWHEEL_NORMAL  :: NORMAL;
    SDL_MOUSEWHEEL_FLIPPED :: FLIPPED;
}

SDL_GetMouseFocus :: () -> *SDL_Window #foreign libSDL2;

SDL_GetMouseState :: (x: *s32, y: *s32) -> Uint32 #foreign libSDL2;

SDL_GetGlobalMouseState :: (x: *s32, y: *s32) -> Uint32 #foreign libSDL2;

SDL_GetRelativeMouseState :: (x: *s32, y: *s32) -> Uint32 #foreign libSDL2;

SDL_WarpMouseInWindow :: (window: *SDL_Window, x: s32, y: s32) #foreign libSDL2;

SDL_WarpMouseGlobal :: (x: s32, y: s32) -> s32 #foreign libSDL2;

SDL_SetRelativeMouseMode :: (enabled: SDL_bool) -> s32 #foreign libSDL2;

SDL_CaptureMouse :: (enabled: SDL_bool) -> s32 #foreign libSDL2;

SDL_GetRelativeMouseMode :: () -> SDL_bool #foreign libSDL2;

SDL_CreateCursor :: (data: *Uint8, mask: *Uint8, w: s32, h: s32, hot_x: s32, hot_y: s32) -> *SDL_Cursor #foreign libSDL2;

SDL_CreateColorCursor :: (surface: *SDL_Surface, hot_x: s32, hot_y: s32) -> *SDL_Cursor #foreign libSDL2;

SDL_CreateSystemCursor :: (id: SDL_SystemCursor) -> *SDL_Cursor #foreign libSDL2;

SDL_SetCursor :: (cursor: *SDL_Cursor) #foreign libSDL2;

SDL_GetCursor :: () -> *SDL_Cursor #foreign libSDL2;

SDL_GetDefaultCursor :: () -> *SDL_Cursor #foreign libSDL2;

SDL_FreeCursor :: (cursor: *SDL_Cursor) #foreign libSDL2;

SDL_ShowCursor :: (toggle: s32) -> s32 #foreign libSDL2;

SDL_GUID :: struct {
    data: [16] Uint8;
}

SDL_GUIDToString :: (guid: SDL_GUID, pszGUID: *s8, cbGUID: s32) #foreign libSDL2;

SDL_GUIDFromString :: (pchGUID: *s8) -> SDL_GUID #foreign libSDL2;

_SDL_Joystick :: struct {}
SDL_Joystick :: _SDL_Joystick;

SDL_JoystickGUID :: SDL_GUID;

SDL_JoystickID :: Sint32;

SDL_JoystickType :: enum u32 {
    UNKNOWN        :: 0;
    GAMECONTROLLER :: 1;
    WHEEL          :: 2;
    ARCADE_STICK   :: 3;
    FLIGHT_STICK   :: 4;
    DANCE_PAD      :: 5;
    GUITAR         :: 6;
    DRUM_KIT       :: 7;
    ARCADE_PAD     :: 8;
    THROTTLE       :: 9;

    SDL_JOYSTICK_TYPE_UNKNOWN        :: UNKNOWN;
    SDL_JOYSTICK_TYPE_GAMECONTROLLER :: GAMECONTROLLER;
    SDL_JOYSTICK_TYPE_WHEEL          :: WHEEL;
    SDL_JOYSTICK_TYPE_ARCADE_STICK   :: ARCADE_STICK;
    SDL_JOYSTICK_TYPE_FLIGHT_STICK   :: FLIGHT_STICK;
    SDL_JOYSTICK_TYPE_DANCE_PAD      :: DANCE_PAD;
    SDL_JOYSTICK_TYPE_GUITAR         :: GUITAR;
    SDL_JOYSTICK_TYPE_DRUM_KIT       :: DRUM_KIT;
    SDL_JOYSTICK_TYPE_ARCADE_PAD     :: ARCADE_PAD;
    SDL_JOYSTICK_TYPE_THROTTLE       :: THROTTLE;
}

SDL_JoystickPowerLevel :: enum s32 {
    UNKNOWN :: -1;
    EMPTY   :: 0;
    LOW     :: 1;
    MEDIUM  :: 2;
    FULL    :: 3;
    WIRED   :: 4;
    MAX     :: 5;

    SDL_JOYSTICK_POWER_UNKNOWN :: UNKNOWN;
    SDL_JOYSTICK_POWER_EMPTY   :: EMPTY;
    SDL_JOYSTICK_POWER_LOW     :: LOW;
    SDL_JOYSTICK_POWER_MEDIUM  :: MEDIUM;
    SDL_JOYSTICK_POWER_FULL    :: FULL;
    SDL_JOYSTICK_POWER_WIRED   :: WIRED;
    SDL_JOYSTICK_POWER_MAX     :: MAX;
}

SDL_LockJoysticks :: () #foreign libSDL2;

SDL_UnlockJoysticks :: () #foreign libSDL2;

SDL_NumJoysticks :: () -> s32 #foreign libSDL2;

SDL_JoystickNameForIndex :: (device_index: s32) -> *s8 #foreign libSDL2;

SDL_JoystickPathForIndex :: (device_index: s32) -> *s8 #foreign libSDL2;

SDL_JoystickGetDevicePlayerIndex :: (device_index: s32) -> s32 #foreign libSDL2;

SDL_JoystickGetDeviceGUID :: (device_index: s32) -> SDL_JoystickGUID #foreign libSDL2;

SDL_JoystickGetDeviceVendor :: (device_index: s32) -> Uint16 #foreign libSDL2;

SDL_JoystickGetDeviceProduct :: (device_index: s32) -> Uint16 #foreign libSDL2;

SDL_JoystickGetDeviceProductVersion :: (device_index: s32) -> Uint16 #foreign libSDL2;

SDL_JoystickGetDeviceType :: (device_index: s32) -> SDL_JoystickType #foreign libSDL2;

SDL_JoystickGetDeviceInstanceID :: (device_index: s32) -> SDL_JoystickID #foreign libSDL2;

SDL_JoystickOpen :: (device_index: s32) -> *SDL_Joystick #foreign libSDL2;

SDL_JoystickFromInstanceID :: (instance_id: SDL_JoystickID) -> *SDL_Joystick #foreign libSDL2;

SDL_JoystickFromPlayerIndex :: (player_index: s32) -> *SDL_Joystick #foreign libSDL2;

SDL_JoystickAttachVirtual :: (type: SDL_JoystickType, naxes: s32, nbuttons: s32, nhats: s32) -> s32 #foreign libSDL2;

SDL_VirtualJoystickDesc :: struct {
    version:        Uint16 #align 2;
    type:           Uint16 #align 2;
    naxes:          Uint16 #align 2;
    nbuttons:       Uint16 #align 2;
    nhats:          Uint16 #align 2;
    vendor_id:      Uint16 #align 2;
    product_id:     Uint16 #align 2;
    padding:        Uint16 #align 2;
    button_mask:    Uint32 #align 4;

    axis_mask:      Uint32 #align 4;

    name:           *s8 #align 8;

    userdata:       *void #align 8;
    Update:         #type (userdata: *void) -> void #c_call #align 8;
    SetPlayerIndex: #type (userdata: *void, player_index: s32) -> void #c_call #align 8;
    Rumble:         #type (userdata: *void, low_frequency_rumble: Uint16, high_frequency_rumble: Uint16) -> s32 #c_call #align 8;
    RumbleTriggers: #type (userdata: *void, left_rumble: Uint16, right_rumble: Uint16) -> s32 #c_call #align 8;
    SetLED:         #type (userdata: *void, red: Uint8, green: Uint8, blue: Uint8) -> s32 #c_call #align 8;
    SendEffect:     #type (userdata: *void, data: *void, size: s32) -> s32 #c_call #align 8;
}

SDL_JoystickAttachVirtualEx :: (desc: *SDL_VirtualJoystickDesc) -> s32 #foreign libSDL2;

SDL_JoystickDetachVirtual :: (device_index: s32) -> s32 #foreign libSDL2;

SDL_JoystickIsVirtual :: (device_index: s32) -> SDL_bool #foreign libSDL2;

SDL_JoystickSetVirtualAxis :: (joystick: *SDL_Joystick, axis: s32, value: Sint16) -> s32 #foreign libSDL2;

SDL_JoystickSetVirtualButton :: (joystick: *SDL_Joystick, button: s32, value: Uint8) -> s32 #foreign libSDL2;

SDL_JoystickSetVirtualHat :: (joystick: *SDL_Joystick, hat: s32, value: Uint8) -> s32 #foreign libSDL2;

SDL_JoystickName :: (joystick: *SDL_Joystick) -> *s8 #foreign libSDL2;

SDL_JoystickPath :: (joystick: *SDL_Joystick) -> *s8 #foreign libSDL2;

SDL_JoystickGetPlayerIndex :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_JoystickSetPlayerIndex :: (joystick: *SDL_Joystick, player_index: s32) #foreign libSDL2;

SDL_JoystickGetGUID :: (joystick: *SDL_Joystick) -> SDL_JoystickGUID #foreign libSDL2;

SDL_JoystickGetVendor :: (joystick: *SDL_Joystick) -> Uint16 #foreign libSDL2;

SDL_JoystickGetProduct :: (joystick: *SDL_Joystick) -> Uint16 #foreign libSDL2;

SDL_JoystickGetProductVersion :: (joystick: *SDL_Joystick) -> Uint16 #foreign libSDL2;

SDL_JoystickGetFirmwareVersion :: (joystick: *SDL_Joystick) -> Uint16 #foreign libSDL2;

SDL_JoystickGetSerial :: (joystick: *SDL_Joystick) -> *s8 #foreign libSDL2;

SDL_JoystickGetType :: (joystick: *SDL_Joystick) -> SDL_JoystickType #foreign libSDL2;

SDL_JoystickGetGUIDString :: (guid: SDL_JoystickGUID, pszGUID: *s8, cbGUID: s32) #foreign libSDL2;

SDL_JoystickGetGUIDFromString :: (pchGUID: *s8) -> SDL_JoystickGUID #foreign libSDL2;

SDL_GetJoystickGUIDInfo :: (guid: SDL_JoystickGUID, vendor: *Uint16, product: *Uint16, version: *Uint16, crc16: *Uint16) #foreign libSDL2;

SDL_JoystickGetAttached :: (joystick: *SDL_Joystick) -> SDL_bool #foreign libSDL2;

SDL_JoystickInstanceID :: (joystick: *SDL_Joystick) -> SDL_JoystickID #foreign libSDL2;

SDL_JoystickNumAxes :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_JoystickNumBalls :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_JoystickNumHats :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_JoystickNumButtons :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_JoystickUpdate :: () #foreign libSDL2;

SDL_JoystickEventState :: (state: s32) -> s32 #foreign libSDL2;

SDL_JoystickGetAxis :: (joystick: *SDL_Joystick, axis: s32) -> Sint16 #foreign libSDL2;

SDL_JoystickGetAxisInitialState :: (joystick: *SDL_Joystick, axis: s32, state: *Sint16) -> SDL_bool #foreign libSDL2;

SDL_JoystickGetHat :: (joystick: *SDL_Joystick, hat: s32) -> Uint8 #foreign libSDL2;

SDL_JoystickGetBall :: (joystick: *SDL_Joystick, ball: s32, dx: *s32, dy: *s32) -> s32 #foreign libSDL2;

SDL_JoystickGetButton :: (joystick: *SDL_Joystick, button: s32) -> Uint8 #foreign libSDL2;

SDL_JoystickRumble :: (joystick: *SDL_Joystick, low_frequency_rumble: Uint16, high_frequency_rumble: Uint16, duration_ms: Uint32) -> s32 #foreign libSDL2;

SDL_JoystickRumbleTriggers :: (joystick: *SDL_Joystick, left_rumble: Uint16, right_rumble: Uint16, duration_ms: Uint32) -> s32 #foreign libSDL2;

SDL_JoystickHasLED :: (joystick: *SDL_Joystick) -> SDL_bool #foreign libSDL2;

SDL_JoystickHasRumble :: (joystick: *SDL_Joystick) -> SDL_bool #foreign libSDL2;

SDL_JoystickHasRumbleTriggers :: (joystick: *SDL_Joystick) -> SDL_bool #foreign libSDL2;

SDL_JoystickSetLED :: (joystick: *SDL_Joystick, red: Uint8, green: Uint8, blue: Uint8) -> s32 #foreign libSDL2;

SDL_JoystickSendEffect :: (joystick: *SDL_Joystick, data: *void, size: s32) -> s32 #foreign libSDL2;

SDL_JoystickClose :: (joystick: *SDL_Joystick) #foreign libSDL2;

SDL_JoystickCurrentPowerLevel :: (joystick: *SDL_Joystick) -> SDL_JoystickPowerLevel #foreign libSDL2;

_SDL_Sensor :: struct {}
SDL_Sensor :: _SDL_Sensor;

SDL_SensorID :: Sint32;

SDL_SensorType :: enum s32 {
    INVALID :: -1;
    UNKNOWN :: 0;
    ACCEL   :: 1;
    GYRO    :: 2;
    ACCEL_L :: 3;
    GYRO_L  :: 4;
    ACCEL_R :: 5;
    GYRO_R  :: 6;

    SDL_SENSOR_INVALID :: INVALID;
    SDL_SENSOR_UNKNOWN :: UNKNOWN;
    SDL_SENSOR_ACCEL   :: ACCEL;
    SDL_SENSOR_GYRO    :: GYRO;
    SDL_SENSOR_ACCEL_L :: ACCEL_L;
    SDL_SENSOR_GYRO_L  :: GYRO_L;
    SDL_SENSOR_ACCEL_R :: ACCEL_R;
    SDL_SENSOR_GYRO_R  :: GYRO_R;
}

SDL_LockSensors :: () #foreign libSDL2;
SDL_UnlockSensors :: () #foreign libSDL2;

SDL_NumSensors :: () -> s32 #foreign libSDL2;

SDL_SensorGetDeviceName :: (device_index: s32) -> *s8 #foreign libSDL2;

SDL_SensorGetDeviceType :: (device_index: s32) -> SDL_SensorType #foreign libSDL2;

SDL_SensorGetDeviceNonPortableType :: (device_index: s32) -> s32 #foreign libSDL2;

SDL_SensorGetDeviceInstanceID :: (device_index: s32) -> SDL_SensorID #foreign libSDL2;

SDL_SensorOpen :: (device_index: s32) -> *SDL_Sensor #foreign libSDL2;

SDL_SensorFromInstanceID :: (instance_id: SDL_SensorID) -> *SDL_Sensor #foreign libSDL2;

SDL_SensorGetName :: (sensor: *SDL_Sensor) -> *s8 #foreign libSDL2;

SDL_SensorGetType :: (sensor: *SDL_Sensor) -> SDL_SensorType #foreign libSDL2;

SDL_SensorGetNonPortableType :: (sensor: *SDL_Sensor) -> s32 #foreign libSDL2;

SDL_SensorGetInstanceID :: (sensor: *SDL_Sensor) -> SDL_SensorID #foreign libSDL2;

SDL_SensorGetData :: (sensor: *SDL_Sensor, data: *float32, num_values: s32) -> s32 #foreign libSDL2;

SDL_SensorGetDataWithTimestamp :: (sensor: *SDL_Sensor, timestamp: *Uint64, data: *float32, num_values: s32) -> s32 #foreign libSDL2;

SDL_SensorClose :: (sensor: *SDL_Sensor) #foreign libSDL2;

SDL_SensorUpdate :: () #foreign libSDL2;

_SDL_GameController :: struct {}
SDL_GameController :: _SDL_GameController;

SDL_GameControllerType :: enum u32 {
    UNKNOWN                      :: 0;
    XBOX360                      :: 1;
    XBOXONE                      :: 2;
    PS3                          :: 3;
    PS4                          :: 4;
    NINTENDO_SWITCH_PRO          :: 5;
    VIRTUAL                      :: 6;
    PS5                          :: 7;
    AMAZON_LUNA                  :: 8;
    GOOGLE_STADIA                :: 9;
    NVIDIA_SHIELD                :: 10;
    NINTENDO_SWITCH_JOYCON_LEFT  :: 11;
    NINTENDO_SWITCH_JOYCON_RIGHT :: 12;
    NINTENDO_SWITCH_JOYCON_PAIR  :: 13;
    MAX                          :: 14;

    SDL_CONTROLLER_TYPE_UNKNOWN                      :: UNKNOWN;
    SDL_CONTROLLER_TYPE_XBOX360                      :: XBOX360;
    SDL_CONTROLLER_TYPE_XBOXONE                      :: XBOXONE;
    SDL_CONTROLLER_TYPE_PS3                          :: PS3;
    SDL_CONTROLLER_TYPE_PS4                          :: PS4;
    SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_PRO          :: NINTENDO_SWITCH_PRO;
    SDL_CONTROLLER_TYPE_VIRTUAL                      :: VIRTUAL;
    SDL_CONTROLLER_TYPE_PS5                          :: PS5;
    SDL_CONTROLLER_TYPE_AMAZON_LUNA                  :: AMAZON_LUNA;
    SDL_CONTROLLER_TYPE_GOOGLE_STADIA                :: GOOGLE_STADIA;
    SDL_CONTROLLER_TYPE_NVIDIA_SHIELD                :: NVIDIA_SHIELD;
    SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_LEFT  :: NINTENDO_SWITCH_JOYCON_LEFT;
    SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_RIGHT :: NINTENDO_SWITCH_JOYCON_RIGHT;
    SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_PAIR  :: NINTENDO_SWITCH_JOYCON_PAIR;
    SDL_CONTROLLER_TYPE_MAX                          :: MAX;
}

SDL_GameControllerBindType :: enum u32 {
    NONE   :: 0;
    BUTTON :: 1;
    AXIS   :: 2;
    HAT    :: 3;

    SDL_CONTROLLER_BINDTYPE_NONE   :: NONE;
    SDL_CONTROLLER_BINDTYPE_BUTTON :: BUTTON;
    SDL_CONTROLLER_BINDTYPE_AXIS   :: AXIS;
    SDL_CONTROLLER_BINDTYPE_HAT    :: HAT;
}

SDL_GameControllerButtonBind :: struct {
    bindType: SDL_GameControllerBindType #align 4;
    value:    union {
        button: s32 #align 4;
        axis:   s32 #align 4;
        hat:    struct {
            hat:      s32 #align 4;
            hat_mask: s32 #align 4;
        };
    };
}

SDL_GameControllerAddMappingsFromRW :: (rw: *SDL_RWops, freerw: s32) -> s32 #foreign libSDL2;

SDL_GameControllerAddMapping :: (mappingString: *s8) -> s32 #foreign libSDL2;

SDL_GameControllerNumMappings :: () -> s32 #foreign libSDL2;

SDL_GameControllerMappingForIndex :: (mapping_index: s32) -> *s8 #foreign libSDL2;

SDL_GameControllerMappingForGUID :: (guid: SDL_JoystickGUID) -> *s8 #foreign libSDL2;

SDL_GameControllerMapping :: (gamecontroller: *SDL_GameController) -> *s8 #foreign libSDL2;

SDL_IsGameController :: (joystick_index: s32) -> SDL_bool #foreign libSDL2;

SDL_GameControllerNameForIndex :: (joystick_index: s32) -> *s8 #foreign libSDL2;

SDL_GameControllerPathForIndex :: (joystick_index: s32) -> *s8 #foreign libSDL2;

SDL_GameControllerTypeForIndex :: (joystick_index: s32) -> SDL_GameControllerType #foreign libSDL2;

SDL_GameControllerMappingForDeviceIndex :: (joystick_index: s32) -> *s8 #foreign libSDL2;

SDL_GameControllerOpen :: (joystick_index: s32) -> *SDL_GameController #foreign libSDL2;

SDL_GameControllerFromInstanceID :: (joyid: SDL_JoystickID) -> *SDL_GameController #foreign libSDL2;

SDL_GameControllerFromPlayerIndex :: (player_index: s32) -> *SDL_GameController #foreign libSDL2;

SDL_GameControllerName :: (gamecontroller: *SDL_GameController) -> *s8 #foreign libSDL2;

SDL_GameControllerPath :: (gamecontroller: *SDL_GameController) -> *s8 #foreign libSDL2;

SDL_GameControllerGetType :: (gamecontroller: *SDL_GameController) -> SDL_GameControllerType #foreign libSDL2;

SDL_GameControllerGetPlayerIndex :: (gamecontroller: *SDL_GameController) -> s32 #foreign libSDL2;

SDL_GameControllerSetPlayerIndex :: (gamecontroller: *SDL_GameController, player_index: s32) #foreign libSDL2;

SDL_GameControllerGetVendor :: (gamecontroller: *SDL_GameController) -> Uint16 #foreign libSDL2;

SDL_GameControllerGetProduct :: (gamecontroller: *SDL_GameController) -> Uint16 #foreign libSDL2;

SDL_GameControllerGetProductVersion :: (gamecontroller: *SDL_GameController) -> Uint16 #foreign libSDL2;

SDL_GameControllerGetFirmwareVersion :: (gamecontroller: *SDL_GameController) -> Uint16 #foreign libSDL2;

SDL_GameControllerGetSerial :: (gamecontroller: *SDL_GameController) -> *s8 #foreign libSDL2;

SDL_GameControllerGetSteamHandle :: (gamecontroller: *SDL_GameController) -> Uint64 #foreign libSDL2;

SDL_GameControllerGetAttached :: (gamecontroller: *SDL_GameController) -> SDL_bool #foreign libSDL2;

SDL_GameControllerGetJoystick :: (gamecontroller: *SDL_GameController) -> *SDL_Joystick #foreign libSDL2;

SDL_GameControllerEventState :: (state: s32) -> s32 #foreign libSDL2;

SDL_GameControllerUpdate :: () #foreign libSDL2;

SDL_GameControllerAxis :: enum s32 {
    INVALID      :: -1;
    LEFTX        :: 0;
    LEFTY        :: 1;
    RIGHTX       :: 2;
    RIGHTY       :: 3;
    TRIGGERLEFT  :: 4;
    TRIGGERRIGHT :: 5;
    MAX          :: 6;

    SDL_CONTROLLER_AXIS_INVALID      :: INVALID;
    SDL_CONTROLLER_AXIS_LEFTX        :: LEFTX;
    SDL_CONTROLLER_AXIS_LEFTY        :: LEFTY;
    SDL_CONTROLLER_AXIS_RIGHTX       :: RIGHTX;
    SDL_CONTROLLER_AXIS_RIGHTY       :: RIGHTY;
    SDL_CONTROLLER_AXIS_TRIGGERLEFT  :: TRIGGERLEFT;
    SDL_CONTROLLER_AXIS_TRIGGERRIGHT :: TRIGGERRIGHT;
    SDL_CONTROLLER_AXIS_MAX          :: MAX;
}

SDL_GameControllerGetAxisFromString :: (str: *s8) -> SDL_GameControllerAxis #foreign libSDL2;

SDL_GameControllerGetStringForAxis :: (axis: SDL_GameControllerAxis) -> *s8 #foreign libSDL2;

SDL_GameControllerGetBindForAxis :: (gamecontroller: *SDL_GameController, axis: SDL_GameControllerAxis) -> SDL_GameControllerButtonBind #foreign libSDL2;

SDL_GameControllerHasAxis :: (gamecontroller: *SDL_GameController, axis: SDL_GameControllerAxis) -> SDL_bool #foreign libSDL2;

SDL_GameControllerGetAxis :: (gamecontroller: *SDL_GameController, axis: SDL_GameControllerAxis) -> Sint16 #foreign libSDL2;

SDL_GameControllerButton :: enum s32 {
    INVALID       :: -1;
    A             :: 0;
    B             :: 1;
    X             :: 2;
    Y             :: 3;
    BACK          :: 4;
    GUIDE         :: 5;
    START         :: 6;
    LEFTSTICK     :: 7;
    RIGHTSTICK    :: 8;
    LEFTSHOULDER  :: 9;
    RIGHTSHOULDER :: 10;
    DPAD_UP       :: 11;
    DPAD_DOWN     :: 12;
    DPAD_LEFT     :: 13;
    DPAD_RIGHT    :: 14;
    MISC1         :: 15;
    PADDLE1       :: 16;
    PADDLE2       :: 17;
    PADDLE3       :: 18;
    PADDLE4       :: 19;
    TOUCHPAD      :: 20;
    MAX           :: 21;

    SDL_CONTROLLER_BUTTON_INVALID       :: INVALID;
    SDL_CONTROLLER_BUTTON_A             :: A;
    SDL_CONTROLLER_BUTTON_B             :: B;
    SDL_CONTROLLER_BUTTON_X             :: X;
    SDL_CONTROLLER_BUTTON_Y             :: Y;
    SDL_CONTROLLER_BUTTON_BACK          :: BACK;
    SDL_CONTROLLER_BUTTON_GUIDE         :: GUIDE;
    SDL_CONTROLLER_BUTTON_START         :: START;
    SDL_CONTROLLER_BUTTON_LEFTSTICK     :: LEFTSTICK;
    SDL_CONTROLLER_BUTTON_RIGHTSTICK    :: RIGHTSTICK;
    SDL_CONTROLLER_BUTTON_LEFTSHOULDER  :: LEFTSHOULDER;
    SDL_CONTROLLER_BUTTON_RIGHTSHOULDER :: RIGHTSHOULDER;
    SDL_CONTROLLER_BUTTON_DPAD_UP       :: DPAD_UP;
    SDL_CONTROLLER_BUTTON_DPAD_DOWN     :: DPAD_DOWN;
    SDL_CONTROLLER_BUTTON_DPAD_LEFT     :: DPAD_LEFT;
    SDL_CONTROLLER_BUTTON_DPAD_RIGHT    :: DPAD_RIGHT;
    SDL_CONTROLLER_BUTTON_MISC1         :: MISC1;
    SDL_CONTROLLER_BUTTON_PADDLE1       :: PADDLE1;
    SDL_CONTROLLER_BUTTON_PADDLE2       :: PADDLE2;
    SDL_CONTROLLER_BUTTON_PADDLE3       :: PADDLE3;
    SDL_CONTROLLER_BUTTON_PADDLE4       :: PADDLE4;
    SDL_CONTROLLER_BUTTON_TOUCHPAD      :: TOUCHPAD;
    SDL_CONTROLLER_BUTTON_MAX           :: MAX;
}

SDL_GameControllerGetButtonFromString :: (str: *s8) -> SDL_GameControllerButton #foreign libSDL2;

SDL_GameControllerGetStringForButton :: (button: SDL_GameControllerButton) -> *s8 #foreign libSDL2;

SDL_GameControllerGetBindForButton :: (gamecontroller: *SDL_GameController, button: SDL_GameControllerButton) -> SDL_GameControllerButtonBind #foreign libSDL2;

SDL_GameControllerHasButton :: (gamecontroller: *SDL_GameController, button: SDL_GameControllerButton) -> SDL_bool #foreign libSDL2;

SDL_GameControllerGetButton :: (gamecontroller: *SDL_GameController, button: SDL_GameControllerButton) -> Uint8 #foreign libSDL2;

SDL_GameControllerGetNumTouchpads :: (gamecontroller: *SDL_GameController) -> s32 #foreign libSDL2;

SDL_GameControllerGetNumTouchpadFingers :: (gamecontroller: *SDL_GameController, touchpad: s32) -> s32 #foreign libSDL2;

SDL_GameControllerGetTouchpadFinger :: (gamecontroller: *SDL_GameController, touchpad: s32, finger: s32, state: *Uint8, x: *float32, y: *float32, pressure: *float32) -> s32 #foreign libSDL2;

SDL_GameControllerHasSensor :: (gamecontroller: *SDL_GameController, type: SDL_SensorType) -> SDL_bool #foreign libSDL2;

SDL_GameControllerSetSensorEnabled :: (gamecontroller: *SDL_GameController, type: SDL_SensorType, enabled: SDL_bool) -> s32 #foreign libSDL2;

SDL_GameControllerIsSensorEnabled :: (gamecontroller: *SDL_GameController, type: SDL_SensorType) -> SDL_bool #foreign libSDL2;

SDL_GameControllerGetSensorDataRate :: (gamecontroller: *SDL_GameController, type: SDL_SensorType) -> float32 #foreign libSDL2;

SDL_GameControllerGetSensorData :: (gamecontroller: *SDL_GameController, type: SDL_SensorType, data: *float32, num_values: s32) -> s32 #foreign libSDL2;

SDL_GameControllerGetSensorDataWithTimestamp :: (gamecontroller: *SDL_GameController, type: SDL_SensorType, timestamp: *Uint64, data: *float32, num_values: s32) -> s32 #foreign libSDL2;

SDL_GameControllerRumble :: (gamecontroller: *SDL_GameController, low_frequency_rumble: Uint16, high_frequency_rumble: Uint16, duration_ms: Uint32) -> s32 #foreign libSDL2;

SDL_GameControllerRumbleTriggers :: (gamecontroller: *SDL_GameController, left_rumble: Uint16, right_rumble: Uint16, duration_ms: Uint32) -> s32 #foreign libSDL2;

SDL_GameControllerHasLED :: (gamecontroller: *SDL_GameController) -> SDL_bool #foreign libSDL2;

SDL_GameControllerHasRumble :: (gamecontroller: *SDL_GameController) -> SDL_bool #foreign libSDL2;

SDL_GameControllerHasRumbleTriggers :: (gamecontroller: *SDL_GameController) -> SDL_bool #foreign libSDL2;

SDL_GameControllerSetLED :: (gamecontroller: *SDL_GameController, red: Uint8, green: Uint8, blue: Uint8) -> s32 #foreign libSDL2;

SDL_GameControllerSendEffect :: (gamecontroller: *SDL_GameController, data: *void, size: s32) -> s32 #foreign libSDL2;

SDL_GameControllerClose :: (gamecontroller: *SDL_GameController) #foreign libSDL2;

SDL_GameControllerGetAppleSFSymbolsNameForButton :: (gamecontroller: *SDL_GameController, button: SDL_GameControllerButton) -> *s8 #foreign libSDL2;

SDL_GameControllerGetAppleSFSymbolsNameForAxis :: (gamecontroller: *SDL_GameController, axis: SDL_GameControllerAxis) -> *s8 #foreign libSDL2;

SDL_TouchID :: Sint64;
SDL_FingerID :: Sint64;

SDL_TouchDeviceType :: enum s32 {
    INVALID           :: -1;
    DIRECT            :: 0;
    INDIRECT_ABSOLUTE :: 1;
    INDIRECT_RELATIVE :: 2;

    SDL_TOUCH_DEVICE_INVALID           :: INVALID;
    SDL_TOUCH_DEVICE_DIRECT            :: DIRECT;
    SDL_TOUCH_DEVICE_INDIRECT_ABSOLUTE :: INDIRECT_ABSOLUTE;
    SDL_TOUCH_DEVICE_INDIRECT_RELATIVE :: INDIRECT_RELATIVE;
}

SDL_Finger :: struct {
    id:       SDL_FingerID #align 8;
    x:        float32 #align 4;
    y:        float32 #align 4;
    pressure: float32 #align 4;

    #scope_module
    _:        [0] u8 #align 8; // Force SDL_Finger alignment to match the C/C++ equivalent
    #scope_export
}

SDL_GetNumTouchDevices :: () -> s32 #foreign libSDL2;

SDL_GetTouchDevice :: (index: s32) -> SDL_TouchID #foreign libSDL2;

SDL_GetTouchName :: (index: s32) -> *s8 #foreign libSDL2;

SDL_GetTouchDeviceType :: (touchID: SDL_TouchID) -> SDL_TouchDeviceType #foreign libSDL2;

SDL_GetNumTouchFingers :: (touchID: SDL_TouchID) -> s32 #foreign libSDL2;

SDL_GetTouchFinger :: (touchID: SDL_TouchID, index: s32) -> *SDL_Finger #foreign libSDL2;

SDL_GestureID :: Sint64;

SDL_RecordGesture :: (touchId: SDL_TouchID) -> s32 #foreign libSDL2;

SDL_SaveAllDollarTemplates :: (dst: *SDL_RWops) -> s32 #foreign libSDL2;

SDL_SaveDollarTemplate :: (gestureId: SDL_GestureID, dst: *SDL_RWops) -> s32 #foreign libSDL2;

SDL_LoadDollarTemplates :: (touchId: SDL_TouchID, src: *SDL_RWops) -> s32 #foreign libSDL2;

SDL_EventType :: enum u32 {
    FIRSTEVENT                                 :: 0;

    QUIT                                       :: 256;

    APP_TERMINATING                            :: 257;

    APP_LOWMEMORY                              :: 258;

    APP_WILLENTERBACKGROUND                    :: 259;

    APP_DIDENTERBACKGROUND                     :: 260;

    APP_WILLENTERFOREGROUND                    :: 261;

    APP_DIDENTERFOREGROUND                     :: 262;

    LOCALECHANGED                              :: 263;

    DISPLAYEVENT                               :: 336;

    WINDOWEVENT                                :: 512;
    SYSWMEVENT                                 :: 513;

    KEYDOWN                                    :: 768;
    KEYUP                                      :: 769;
    TEXTEDITING                                :: 770;
    TEXTINPUT                                  :: 771;
    KEYMAPCHANGED                              :: 772;

    TEXTEDITING_EXT                            :: 773;

    MOUSEMOTION                                :: 1024;
    MOUSEBUTTONDOWN                            :: 1025;
    MOUSEBUTTONUP                              :: 1026;
    MOUSEWHEEL                                 :: 1027;

    JOYAXISMOTION                              :: 1536;
    JOYBALLMOTION                              :: 1537;
    JOYHATMOTION                               :: 1538;
    JOYBUTTONDOWN                              :: 1539;
    JOYBUTTONUP                                :: 1540;
    JOYDEVICEADDED                             :: 1541;
    JOYDEVICEREMOVED                           :: 1542;
    JOYBATTERYUPDATED                          :: 1543;

    CONTROLLERAXISMOTION                       :: 1616;
    CONTROLLERBUTTONDOWN                       :: 1617;
    CONTROLLERBUTTONUP                         :: 1618;
    CONTROLLERDEVICEADDED                      :: 1619;
    CONTROLLERDEVICEREMOVED                    :: 1620;
    CONTROLLERDEVICEREMAPPED                   :: 1621;
    CONTROLLERTOUCHPADDOWN                     :: 1622;
    CONTROLLERTOUCHPADMOTION                   :: 1623;
    CONTROLLERTOUCHPADUP                       :: 1624;
    CONTROLLERSENSORUPDATE                     :: 1625;
    CONTROLLERUPDATECOMPLETE_RESERVED_FOR_SDL3 :: 1626;
    CONTROLLERSTEAMHANDLEUPDATED               :: 1627;

    FINGERDOWN                                 :: 1792;
    FINGERUP                                   :: 1793;
    FINGERMOTION                               :: 1794;

    DOLLARGESTURE                              :: 2048;
    DOLLARRECORD                               :: 2049;
    MULTIGESTURE                               :: 2050;

    CLIPBOARDUPDATE                            :: 2304;

    DROPFILE                                   :: 4096;
    DROPTEXT                                   :: 4097;
    DROPBEGIN                                  :: 4098;
    DROPCOMPLETE                               :: 4099;

    AUDIODEVICEADDED                           :: 4352;
    AUDIODEVICEREMOVED                         :: 4353;

    SENSORUPDATE                               :: 4608;

    RENDER_TARGETS_RESET                       :: 8192;
    RENDER_DEVICE_RESET                        :: 8193;

    POLLSENTINEL                               :: 32512;

    USEREVENT                                  :: 32768;

    LASTEVENT                                  :: 65535;

    SDL_FIRSTEVENT                                 :: FIRSTEVENT;

    SDL_QUIT                                       :: QUIT;

    SDL_APP_TERMINATING                            :: APP_TERMINATING;

    SDL_APP_LOWMEMORY                              :: APP_LOWMEMORY;

    SDL_APP_WILLENTERBACKGROUND                    :: APP_WILLENTERBACKGROUND;

    SDL_APP_DIDENTERBACKGROUND                     :: APP_DIDENTERBACKGROUND;

    SDL_APP_WILLENTERFOREGROUND                    :: APP_WILLENTERFOREGROUND;

    SDL_APP_DIDENTERFOREGROUND                     :: APP_DIDENTERFOREGROUND;

    SDL_LOCALECHANGED                              :: LOCALECHANGED;

    SDL_DISPLAYEVENT                               :: DISPLAYEVENT;

    SDL_WINDOWEVENT                                :: WINDOWEVENT;
    SDL_SYSWMEVENT                                 :: SYSWMEVENT;

    SDL_KEYDOWN                                    :: KEYDOWN;
    SDL_KEYUP                                      :: KEYUP;
    SDL_TEXTEDITING                                :: TEXTEDITING;
    SDL_TEXTINPUT                                  :: TEXTINPUT;
    SDL_KEYMAPCHANGED                              :: KEYMAPCHANGED;

    SDL_TEXTEDITING_EXT                            :: TEXTEDITING_EXT;

    SDL_MOUSEMOTION                                :: MOUSEMOTION;
    SDL_MOUSEBUTTONDOWN                            :: MOUSEBUTTONDOWN;
    SDL_MOUSEBUTTONUP                              :: MOUSEBUTTONUP;
    SDL_MOUSEWHEEL                                 :: MOUSEWHEEL;

    SDL_JOYAXISMOTION                              :: JOYAXISMOTION;
    SDL_JOYBALLMOTION                              :: JOYBALLMOTION;
    SDL_JOYHATMOTION                               :: JOYHATMOTION;
    SDL_JOYBUTTONDOWN                              :: JOYBUTTONDOWN;
    SDL_JOYBUTTONUP                                :: JOYBUTTONUP;
    SDL_JOYDEVICEADDED                             :: JOYDEVICEADDED;
    SDL_JOYDEVICEREMOVED                           :: JOYDEVICEREMOVED;
    SDL_JOYBATTERYUPDATED                          :: JOYBATTERYUPDATED;

    SDL_CONTROLLERAXISMOTION                       :: CONTROLLERAXISMOTION;
    SDL_CONTROLLERBUTTONDOWN                       :: CONTROLLERBUTTONDOWN;
    SDL_CONTROLLERBUTTONUP                         :: CONTROLLERBUTTONUP;
    SDL_CONTROLLERDEVICEADDED                      :: CONTROLLERDEVICEADDED;
    SDL_CONTROLLERDEVICEREMOVED                    :: CONTROLLERDEVICEREMOVED;
    SDL_CONTROLLERDEVICEREMAPPED                   :: CONTROLLERDEVICEREMAPPED;
    SDL_CONTROLLERTOUCHPADDOWN                     :: CONTROLLERTOUCHPADDOWN;
    SDL_CONTROLLERTOUCHPADMOTION                   :: CONTROLLERTOUCHPADMOTION;
    SDL_CONTROLLERTOUCHPADUP                       :: CONTROLLERTOUCHPADUP;
    SDL_CONTROLLERSENSORUPDATE                     :: CONTROLLERSENSORUPDATE;
    SDL_CONTROLLERUPDATECOMPLETE_RESERVED_FOR_SDL3 :: CONTROLLERUPDATECOMPLETE_RESERVED_FOR_SDL3;
    SDL_CONTROLLERSTEAMHANDLEUPDATED               :: CONTROLLERSTEAMHANDLEUPDATED;

    SDL_FINGERDOWN                                 :: FINGERDOWN;
    SDL_FINGERUP                                   :: FINGERUP;
    SDL_FINGERMOTION                               :: FINGERMOTION;

    SDL_DOLLARGESTURE                              :: DOLLARGESTURE;
    SDL_DOLLARRECORD                               :: DOLLARRECORD;
    SDL_MULTIGESTURE                               :: MULTIGESTURE;

    SDL_CLIPBOARDUPDATE                            :: CLIPBOARDUPDATE;

    SDL_DROPFILE                                   :: DROPFILE;
    SDL_DROPTEXT                                   :: DROPTEXT;
    SDL_DROPBEGIN                                  :: DROPBEGIN;
    SDL_DROPCOMPLETE                               :: DROPCOMPLETE;

    SDL_AUDIODEVICEADDED                           :: AUDIODEVICEADDED;
    SDL_AUDIODEVICEREMOVED                         :: AUDIODEVICEREMOVED;

    SDL_SENSORUPDATE                               :: SENSORUPDATE;

    SDL_RENDER_TARGETS_RESET                       :: RENDER_TARGETS_RESET;
    SDL_RENDER_DEVICE_RESET                        :: RENDER_DEVICE_RESET;

    SDL_POLLSENTINEL                               :: POLLSENTINEL;

    SDL_USEREVENT                                  :: USEREVENT;

    SDL_LASTEVENT                                  :: LASTEVENT;
}

SDL_CommonEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
}

SDL_DisplayEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    display:   Uint32 #align 4;
    event:     Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    data1:     Sint32 #align 4;
}

SDL_WindowEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    event:     Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    data1:     Sint32 #align 4;
    data2:     Sint32 #align 4;
}

SDL_KeyboardEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    state:     Uint8;
    repeat:    Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    keysym:    SDL_Keysym #align 4;
}

SDL_TextEditingEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    text:      [32] s8;
    start:     Sint32 #align 4;
    length:    Sint32 #align 4;
}

SDL_TextEditingExtEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    text:      *s8 #align 8;
    start:     Sint32 #align 4;
    length:    Sint32 #align 4;
}

SDL_TextInputEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    text:      [32] s8;
}

SDL_MouseMotionEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    which:     Uint32 #align 4;
    state:     Uint32 #align 4;
    x:         Sint32 #align 4;
    y:         Sint32 #align 4;
    xrel:      Sint32 #align 4;
    yrel:      Sint32 #align 4;
}

SDL_MouseButtonEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    which:     Uint32 #align 4;
    button:    Uint8;
    state:     Uint8;
    clicks:    Uint8;
    padding1:  Uint8;
    x:         Sint32 #align 4;
    y:         Sint32 #align 4;
}

SDL_MouseWheelEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    which:     Uint32 #align 4;
    x:         Sint32 #align 4;
    y:         Sint32 #align 4;
    direction: Uint32 #align 4;
    preciseX:  float32 #align 4;
    preciseY:  float32 #align 4;
    mouseX:    Sint32 #align 4;
    mouseY:    Sint32 #align 4;
}

SDL_JoyAxisEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    axis:      Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    value:     Sint16 #align 2;
    padding4:  Uint16 #align 2;
}

SDL_JoyBallEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    ball:      Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    xrel:      Sint16 #align 2;
    yrel:      Sint16 #align 2;
}

SDL_JoyHatEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    hat:       Uint8;
    value:     Uint8;

    padding1:  Uint8;
    padding2:  Uint8;
}

SDL_JoyButtonEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    button:    Uint8;
    state:     Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
}

SDL_JoyDeviceEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     Sint32 #align 4;
}

SDL_JoyBatteryEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    level:     SDL_JoystickPowerLevel #align 4;
}

SDL_ControllerAxisEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    axis:      Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
    value:     Sint16 #align 2;
    padding4:  Uint16 #align 2;
}

SDL_ControllerButtonEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    button:    Uint8;
    state:     Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
}

SDL_ControllerDeviceEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     Sint32 #align 4;
}

SDL_ControllerTouchpadEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     SDL_JoystickID #align 4;
    touchpad:  Sint32 #align 4;
    finger:    Sint32 #align 4;
    x:         float32 #align 4;
    y:         float32 #align 4;
    pressure:  float32 #align 4;
}

SDL_ControllerSensorEvent :: struct {
    type:         Uint32 #align 4;
    timestamp:    Uint32 #align 4;
    which:        SDL_JoystickID #align 4;
    sensor:       Sint32 #align 4;
    data:         [3] float32 #align 4;
    timestamp_us: Uint64 #align 8;
}

SDL_AudioDeviceEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    which:     Uint32 #align 4;
    iscapture: Uint8;
    padding1:  Uint8;
    padding2:  Uint8;
    padding3:  Uint8;
}

SDL_TouchFingerEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    touchId:   SDL_TouchID #align 8;
    fingerId:  SDL_FingerID #align 8;
    x:         float32 #align 4;
    y:         float32 #align 4;
    dx:        float32 #align 4;
    dy:        float32 #align 4;
    pressure:  float32 #align 4;
    windowID:  Uint32 #align 4;
}

SDL_MultiGestureEvent :: struct {
    type:       Uint32 #align 4;
    timestamp:  Uint32 #align 4;
    touchId:    SDL_TouchID #align 8;
    dTheta:     float32 #align 4;
    dDist:      float32 #align 4;
    x:          float32 #align 4;
    y:          float32 #align 4;
    numFingers: Uint16 #align 2;
    padding:    Uint16 #align 2;

    #scope_module
    _:          [0] u8 #align 8; // Force SDL_MultiGestureEvent alignment to match the C/C++ equivalent
    #scope_export
}

SDL_DollarGestureEvent :: struct {
    type:       Uint32 #align 4;
    timestamp:  Uint32 #align 4;
    touchId:    SDL_TouchID #align 8;
    gestureId:  SDL_GestureID #align 8;
    numFingers: Uint32 #align 4;
    error:      float32 #align 4;
    x:          float32 #align 4;
    y:          float32 #align 4;
}

SDL_DropEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    file:      *s8 #align 8;
    windowID:  Uint32 #align 4;

    #scope_module
    _:         [0] u8 #align 8; // Force SDL_DropEvent alignment to match the C/C++ equivalent
    #scope_export
}

SDL_SensorEvent :: struct {
    type:         Uint32 #align 4;
    timestamp:    Uint32 #align 4;
    which:        Sint32 #align 4;
    data:         [6] float32 #align 4;
    timestamp_us: Uint64 #align 8;
}

SDL_QuitEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
}

SDL_UserEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    windowID:  Uint32 #align 4;
    code:      Sint32 #align 4;
    data1:     *void #align 8;
    data2:     *void #align 8;
}

SDL_SysWMEvent :: struct {
    type:      Uint32 #align 4;
    timestamp: Uint32 #align 4;
    msg:       *SDL_SysWMmsg #align 8;
}

SDL_Event :: union {
    type:      Uint32 #align 4;
    common:    SDL_CommonEvent #align 4;
    display:   SDL_DisplayEvent #align 4;
    window:    SDL_WindowEvent #align 4;
    key:       SDL_KeyboardEvent #align 4;
    edit:      SDL_TextEditingEvent #align 4;
    editExt:   SDL_TextEditingExtEvent #align 8;
    text:      SDL_TextInputEvent #align 4;
    motion:    SDL_MouseMotionEvent #align 4;
    button:    SDL_MouseButtonEvent #align 4;
    wheel:     SDL_MouseWheelEvent #align 4;
    jaxis:     SDL_JoyAxisEvent #align 4;
    jball:     SDL_JoyBallEvent #align 4;
    jhat:      SDL_JoyHatEvent #align 4;
    jbutton:   SDL_JoyButtonEvent #align 4;
    jdevice:   SDL_JoyDeviceEvent #align 4;
    jbattery:  SDL_JoyBatteryEvent #align 4;
    caxis:     SDL_ControllerAxisEvent #align 4;
    cbutton:   SDL_ControllerButtonEvent #align 4;
    cdevice:   SDL_ControllerDeviceEvent #align 4;
    ctouchpad: SDL_ControllerTouchpadEvent #align 4;
    csensor:   SDL_ControllerSensorEvent #align 8;
    adevice:   SDL_AudioDeviceEvent #align 4;
    sensor:    SDL_SensorEvent #align 8;
    quit:      SDL_QuitEvent #align 4;
    user:      SDL_UserEvent #align 8;
    syswm:     SDL_SysWMEvent #align 8;
    tfinger:   SDL_TouchFingerEvent #align 8;
    mgesture:  SDL_MultiGestureEvent #align 8;
    dgesture:  SDL_DollarGestureEvent #align 8;
    drop:      SDL_DropEvent #align 8;

    padding:   [56] Uint8;
}

SDL_PumpEvents :: () #foreign libSDL2;

SDL_eventaction :: enum u32 {
    ADDEVENT  :: 0;
    PEEKEVENT :: 1;
    GETEVENT  :: 2;

    SDL_ADDEVENT  :: ADDEVENT;
    SDL_PEEKEVENT :: PEEKEVENT;
    SDL_GETEVENT  :: GETEVENT;
}

SDL_PeepEvents :: (events: *SDL_Event, numevents: s32, action: SDL_eventaction, minType: Uint32, maxType: Uint32) -> s32 #foreign libSDL2;

SDL_HasEvent :: (type: Uint32) -> SDL_bool #foreign libSDL2;

SDL_HasEvents :: (minType: Uint32, maxType: Uint32) -> SDL_bool #foreign libSDL2;

SDL_FlushEvent :: (type: Uint32) #foreign libSDL2;

SDL_FlushEvents :: (minType: Uint32, maxType: Uint32) #foreign libSDL2;

SDL_PollEvent :: (event: *SDL_Event) -> s32 #foreign libSDL2;

SDL_WaitEvent :: (event: *SDL_Event) -> s32 #foreign libSDL2;

SDL_WaitEventTimeout :: (event: *SDL_Event, timeout: s32) -> s32 #foreign libSDL2;

SDL_PushEvent :: (event: *SDL_Event) -> s32 #foreign libSDL2;

SDL_EventFilter :: #type (userdata: *void, event: *SDL_Event) -> s32 #c_call;

SDL_SetEventFilter :: (filter: SDL_EventFilter, userdata: *void) #foreign libSDL2;

SDL_GetEventFilter :: (filter: *SDL_EventFilter, userdata: **void) -> SDL_bool #foreign libSDL2;

SDL_AddEventWatch :: (filter: SDL_EventFilter, userdata: *void) #foreign libSDL2;

SDL_DelEventWatch :: (filter: SDL_EventFilter, userdata: *void) #foreign libSDL2;

SDL_FilterEvents :: (filter: SDL_EventFilter, userdata: *void) #foreign libSDL2;

SDL_EventState :: (type: Uint32, state: s32) -> Uint8 #foreign libSDL2;

SDL_RegisterEvents :: (numevents: s32) -> Uint32 #foreign libSDL2;

SDL_GetBasePath :: () -> *s8 #foreign libSDL2;

SDL_GetPrefPath :: (org: *s8, app: *s8) -> *s8 #foreign libSDL2;

_SDL_Haptic :: struct {}
SDL_Haptic :: _SDL_Haptic;

SDL_HapticDirection :: struct {
    type: Uint8;
    dir:  [3] Sint32 #align 4;
}

SDL_HapticConstant :: struct {
    type:          Uint16 #align 2;
    direction:     SDL_HapticDirection #align 4;

    length:        Uint32 #align 4;
    delay:         Uint16 #align 2;

    button:        Uint16 #align 2;
    interval:      Uint16 #align 2;

    level:         Sint16 #align 2;

    attack_length: Uint16 #align 2;
    attack_level:  Uint16 #align 2;
    fade_length:   Uint16 #align 2;
    fade_level:    Uint16 #align 2;
}

SDL_HapticPeriodic :: struct {
    type:          Uint16 #align 2;

    direction:     SDL_HapticDirection #align 4;

    length:        Uint32 #align 4;
    delay:         Uint16 #align 2;

    button:        Uint16 #align 2;
    interval:      Uint16 #align 2;

    period:        Uint16 #align 2;
    magnitude:     Sint16 #align 2;
    offset:        Sint16 #align 2;
    phase:         Uint16 #align 2;

    attack_length: Uint16 #align 2;
    attack_level:  Uint16 #align 2;
    fade_length:   Uint16 #align 2;
    fade_level:    Uint16 #align 2;

    #scope_module
    _:             [0] u8 #align 4; // Force SDL_HapticPeriodic alignment to match the C/C++ equivalent
    #scope_export
}

SDL_HapticCondition :: struct {
    type:        Uint16 #align 2;

    direction:   SDL_HapticDirection #align 4;

    length:      Uint32 #align 4;
    delay:       Uint16 #align 2;

    button:      Uint16 #align 2;
    interval:    Uint16 #align 2;

    right_sat:   [3] Uint16 #align 2;
    left_sat:    [3] Uint16 #align 2;
    right_coeff: [3] Sint16 #align 2;
    left_coeff:  [3] Sint16 #align 2;
    deadband:    [3] Uint16 #align 2;
    center:      [3] Sint16 #align 2;

    #scope_module
    _:           [0] u8 #align 4; // Force SDL_HapticCondition alignment to match the C/C++ equivalent
    #scope_export
}

SDL_HapticRamp :: struct {
    type:          Uint16 #align 2;
    direction:     SDL_HapticDirection #align 4;

    length:        Uint32 #align 4;
    delay:         Uint16 #align 2;

    button:        Uint16 #align 2;
    interval:      Uint16 #align 2;

    start:         Sint16 #align 2;
    end:           Sint16 #align 2;

    attack_length: Uint16 #align 2;
    attack_level:  Uint16 #align 2;
    fade_length:   Uint16 #align 2;
    fade_level:    Uint16 #align 2;

    #scope_module
    _:             [0] u8 #align 4; // Force SDL_HapticRamp alignment to match the C/C++ equivalent
    #scope_export
}

SDL_HapticLeftRight :: struct {
    type:            Uint16 #align 2;

    length:          Uint32 #align 4;

    large_magnitude: Uint16 #align 2;
    small_magnitude: Uint16 #align 2;
}

SDL_HapticCustom :: struct {
    type:          Uint16 #align 2;
    direction:     SDL_HapticDirection #align 4;

    length:        Uint32 #align 4;
    delay:         Uint16 #align 2;

    button:        Uint16 #align 2;
    interval:      Uint16 #align 2;

    channels:      Uint8;
    period:        Uint16 #align 2;
    samples:       Uint16 #align 2;
    data:          *Uint16 #align 8;

    attack_length: Uint16 #align 2;
    attack_level:  Uint16 #align 2;
    fade_length:   Uint16 #align 2;
    fade_level:    Uint16 #align 2;
}

SDL_HapticEffect :: union {
    type:      Uint16 #align 2;
    constant:  SDL_HapticConstant #align 4;
    periodic:  SDL_HapticPeriodic #align 4;
    condition: SDL_HapticCondition #align 4;
    ramp:      SDL_HapticRamp #align 4;
    leftright: SDL_HapticLeftRight #align 4;
    custom:    SDL_HapticCustom #align 8;
}

SDL_NumHaptics :: () -> s32 #foreign libSDL2;

SDL_HapticName :: (device_index: s32) -> *s8 #foreign libSDL2;

SDL_HapticOpen :: (device_index: s32) -> *SDL_Haptic #foreign libSDL2;

SDL_HapticOpened :: (device_index: s32) -> s32 #foreign libSDL2;

SDL_HapticIndex :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_MouseIsHaptic :: () -> s32 #foreign libSDL2;

SDL_HapticOpenFromMouse :: () -> *SDL_Haptic #foreign libSDL2;

SDL_JoystickIsHaptic :: (joystick: *SDL_Joystick) -> s32 #foreign libSDL2;

SDL_HapticOpenFromJoystick :: (joystick: *SDL_Joystick) -> *SDL_Haptic #foreign libSDL2;

SDL_HapticClose :: (haptic: *SDL_Haptic) #foreign libSDL2;

SDL_HapticNumEffects :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticNumEffectsPlaying :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticQuery :: (haptic: *SDL_Haptic) -> u32 #foreign libSDL2;

SDL_HapticNumAxes :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticEffectSupported :: (haptic: *SDL_Haptic, effect: *SDL_HapticEffect) -> s32 #foreign libSDL2;

SDL_HapticNewEffect :: (haptic: *SDL_Haptic, effect: *SDL_HapticEffect) -> s32 #foreign libSDL2;

SDL_HapticUpdateEffect :: (haptic: *SDL_Haptic, effect: s32, data: *SDL_HapticEffect) -> s32 #foreign libSDL2;

SDL_HapticRunEffect :: (haptic: *SDL_Haptic, effect: s32, iterations: Uint32) -> s32 #foreign libSDL2;

SDL_HapticStopEffect :: (haptic: *SDL_Haptic, effect: s32) -> s32 #foreign libSDL2;

SDL_HapticDestroyEffect :: (haptic: *SDL_Haptic, effect: s32) #foreign libSDL2;

SDL_HapticGetEffectStatus :: (haptic: *SDL_Haptic, effect: s32) -> s32 #foreign libSDL2;

SDL_HapticSetGain :: (haptic: *SDL_Haptic, gain: s32) -> s32 #foreign libSDL2;

SDL_HapticSetAutocenter :: (haptic: *SDL_Haptic, autocenter: s32) -> s32 #foreign libSDL2;

SDL_HapticPause :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticUnpause :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticStopAll :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticRumbleSupported :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticRumbleInit :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_HapticRumblePlay :: (haptic: *SDL_Haptic, strength: float32, length: Uint32) -> s32 #foreign libSDL2;

SDL_HapticRumbleStop :: (haptic: *SDL_Haptic) -> s32 #foreign libSDL2;

SDL_hid_device_ :: struct {}
SDL_hid_device :: SDL_hid_device_;

SDL_hid_device_info :: struct {
    path:                *s8 #align 8;

    vendor_id:           u16 #align 2;

    product_id:          u16 #align 2;

    serial_number:       *SDL_WChar #align 8;

    release_number:      u16 #align 2;

    manufacturer_string: *SDL_WChar #align 8;

    product_string:      *SDL_WChar #align 8;

    usage_page:          u16 #align 2;

    usage:               u16 #align 2;

    interface_number:    s32 #align 4;

    interface_class:     s32 #align 4;
    interface_subclass:  s32 #align 4;
    interface_protocol:  s32 #align 4;

    next:                *SDL_hid_device_info #align 8;
}

SDL_hid_init :: () -> s32 #foreign libSDL2;

SDL_hid_exit :: () -> s32 #foreign libSDL2;

SDL_hid_device_change_count :: () -> Uint32 #foreign libSDL2;

SDL_hid_enumerate :: (vendor_id: u16, product_id: u16) -> *SDL_hid_device_info #foreign libSDL2;

SDL_hid_free_enumeration :: (devs: *SDL_hid_device_info) #foreign libSDL2;

SDL_hid_open :: (vendor_id: u16, product_id: u16, serial_number: *SDL_WChar) -> *SDL_hid_device #foreign libSDL2;

SDL_hid_open_path :: (path: *s8, bExclusive: s32) -> *SDL_hid_device #foreign libSDL2;

SDL_hid_write :: (dev: *SDL_hid_device, data: *u8, length: u64) -> s32 #foreign libSDL2;

SDL_hid_read_timeout :: (dev: *SDL_hid_device, data: *u8, length: u64, milliseconds: s32) -> s32 #foreign libSDL2;

SDL_hid_read :: (dev: *SDL_hid_device, data: *u8, length: u64) -> s32 #foreign libSDL2;

SDL_hid_set_nonblocking :: (dev: *SDL_hid_device, nonblock: s32) -> s32 #foreign libSDL2;

SDL_hid_send_feature_report :: (dev: *SDL_hid_device, data: *u8, length: u64) -> s32 #foreign libSDL2;

SDL_hid_get_feature_report :: (dev: *SDL_hid_device, data: *u8, length: u64) -> s32 #foreign libSDL2;

SDL_hid_close :: (dev: *SDL_hid_device) #foreign libSDL2;

SDL_hid_get_manufacturer_string :: (dev: *SDL_hid_device, _string: *SDL_WChar, maxlen: u64) -> s32 #foreign libSDL2;

SDL_hid_get_product_string :: (dev: *SDL_hid_device, _string: *SDL_WChar, maxlen: u64) -> s32 #foreign libSDL2;

SDL_hid_get_serial_number_string :: (dev: *SDL_hid_device, _string: *SDL_WChar, maxlen: u64) -> s32 #foreign libSDL2;

SDL_hid_get_indexed_string :: (dev: *SDL_hid_device, string_index: s32, _string: *SDL_WChar, maxlen: u64) -> s32 #foreign libSDL2;

SDL_hid_ble_scan :: (active: SDL_bool) #foreign libSDL2;

SDL_HintPriority :: enum u32 {
    DEFAULT  :: 0;
    NORMAL   :: 1;
    OVERRIDE :: 2;

    SDL_HINT_DEFAULT  :: DEFAULT;
    SDL_HINT_NORMAL   :: NORMAL;
    SDL_HINT_OVERRIDE :: OVERRIDE;
}

SDL_SetHintWithPriority :: (name: *s8, value: *s8, priority: SDL_HintPriority) -> SDL_bool #foreign libSDL2;

SDL_SetHint :: (name: *s8, value: *s8) -> SDL_bool #foreign libSDL2;

SDL_ResetHint :: (name: *s8) -> SDL_bool #foreign libSDL2;

SDL_ResetHints :: () #foreign libSDL2;

SDL_GetHint :: (name: *s8) -> *s8 #foreign libSDL2;

SDL_GetHintBoolean :: (name: *s8, default_value: SDL_bool) -> SDL_bool #foreign libSDL2;

SDL_HintCallback :: #type (userdata: *void, name: *s8, oldValue: *s8, newValue: *s8) -> void #c_call;

SDL_AddHintCallback :: (name: *s8, callback: SDL_HintCallback, userdata: *void) #foreign libSDL2;

SDL_DelHintCallback :: (name: *s8, callback: SDL_HintCallback, userdata: *void) #foreign libSDL2;

SDL_ClearHints :: () #foreign libSDL2;

SDL_LoadObject :: (sofile: *s8) -> *void #foreign libSDL2;

SDL_LoadFunction :: (handle: *void, name: *s8) -> *void #foreign libSDL2;

SDL_UnloadObject :: (handle: *void) #foreign libSDL2;

SDL_LogCategory :: enum u32 {
    APPLICATION :: 0;
    ERROR       :: 1;
    ASSERT      :: 2;
    SYSTEM      :: 3;
    AUDIO       :: 4;
    VIDEO       :: 5;
    RENDER      :: 6;
    INPUT       :: 7;
    TEST        :: 8;

    RESERVED1   :: 9;
    RESERVED2   :: 10;
    RESERVED3   :: 11;
    RESERVED4   :: 12;
    RESERVED5   :: 13;
    RESERVED6   :: 14;
    RESERVED7   :: 15;
    RESERVED8   :: 16;
    RESERVED9   :: 17;
    RESERVED10  :: 18;

    CUSTOM      :: 19;

    SDL_LOG_CATEGORY_APPLICATION :: APPLICATION;
    SDL_LOG_CATEGORY_ERROR       :: ERROR;
    SDL_LOG_CATEGORY_ASSERT      :: ASSERT;
    SDL_LOG_CATEGORY_SYSTEM      :: SYSTEM;
    SDL_LOG_CATEGORY_AUDIO       :: AUDIO;
    SDL_LOG_CATEGORY_VIDEO       :: VIDEO;
    SDL_LOG_CATEGORY_RENDER      :: RENDER;
    SDL_LOG_CATEGORY_INPUT       :: INPUT;
    SDL_LOG_CATEGORY_TEST        :: TEST;

    SDL_LOG_CATEGORY_RESERVED1   :: RESERVED1;
    SDL_LOG_CATEGORY_RESERVED2   :: RESERVED2;
    SDL_LOG_CATEGORY_RESERVED3   :: RESERVED3;
    SDL_LOG_CATEGORY_RESERVED4   :: RESERVED4;
    SDL_LOG_CATEGORY_RESERVED5   :: RESERVED5;
    SDL_LOG_CATEGORY_RESERVED6   :: RESERVED6;
    SDL_LOG_CATEGORY_RESERVED7   :: RESERVED7;
    SDL_LOG_CATEGORY_RESERVED8   :: RESERVED8;
    SDL_LOG_CATEGORY_RESERVED9   :: RESERVED9;
    SDL_LOG_CATEGORY_RESERVED10  :: RESERVED10;

    SDL_LOG_CATEGORY_CUSTOM      :: CUSTOM;
}

SDL_LogPriority :: enum u32 {
    LOG_PRIORITY_VERBOSE  :: 1;
    LOG_PRIORITY_DEBUG    :: 2;
    LOG_PRIORITY_INFO     :: 3;
    LOG_PRIORITY_WARN     :: 4;
    LOG_PRIORITY_ERROR    :: 5;
    LOG_PRIORITY_CRITICAL :: 6;
    NUM_LOG_PRIORITIES    :: 7;

    SDL_LOG_PRIORITY_VERBOSE  :: LOG_PRIORITY_VERBOSE;
    SDL_LOG_PRIORITY_DEBUG    :: LOG_PRIORITY_DEBUG;
    SDL_LOG_PRIORITY_INFO     :: LOG_PRIORITY_INFO;
    SDL_LOG_PRIORITY_WARN     :: LOG_PRIORITY_WARN;
    SDL_LOG_PRIORITY_ERROR    :: LOG_PRIORITY_ERROR;
    SDL_LOG_PRIORITY_CRITICAL :: LOG_PRIORITY_CRITICAL;
    SDL_NUM_LOG_PRIORITIES    :: NUM_LOG_PRIORITIES;
}

SDL_LogSetAllPriority :: (priority: SDL_LogPriority) #foreign libSDL2;

SDL_LogSetPriority :: (category: s32, priority: SDL_LogPriority) #foreign libSDL2;

SDL_LogGetPriority :: (category: s32) -> SDL_LogPriority #foreign libSDL2;

SDL_LogResetPriorities :: () #foreign libSDL2;

SDL_Log :: (fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogVerbose :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogDebug :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogInfo :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogWarn :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogError :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogCritical :: (category: s32, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogMessage :: (category: s32, priority: SDL_LogPriority, fmt: *s8, __args: ..Any) #foreign libSDL2;

SDL_LogMessageV :: (category: s32, priority: SDL_LogPriority, fmt: *s8, ap: C_Va_List_Arg) #foreign libSDL2;

SDL_LogOutputFunction :: #type (userdata: *void, category: s32, priority: SDL_LogPriority, message: *s8) -> void #c_call;

SDL_LogGetOutputFunction :: (callback: *SDL_LogOutputFunction, userdata: **void) #foreign libSDL2;

SDL_LogSetOutputFunction :: (callback: SDL_LogOutputFunction, userdata: *void) #foreign libSDL2;

SDL_MessageBoxFlags :: enum u32 {
    ERROR                 :: 16;
    WARNING               :: 32;
    INFORMATION           :: 64;
    BUTTONS_LEFT_TO_RIGHT :: 128;
    BUTTONS_RIGHT_TO_LEFT :: 256;

    SDL_MESSAGEBOX_ERROR                 :: ERROR;
    SDL_MESSAGEBOX_WARNING               :: WARNING;
    SDL_MESSAGEBOX_INFORMATION           :: INFORMATION;
    SDL_MESSAGEBOX_BUTTONS_LEFT_TO_RIGHT :: BUTTONS_LEFT_TO_RIGHT;
    SDL_MESSAGEBOX_BUTTONS_RIGHT_TO_LEFT :: BUTTONS_RIGHT_TO_LEFT;
}

SDL_MessageBoxButtonFlags :: enum u32 {
    RETURNKEY_DEFAULT :: 1;
    ESCAPEKEY_DEFAULT :: 2;

    SDL_MESSAGEBOX_BUTTON_RETURNKEY_DEFAULT :: RETURNKEY_DEFAULT;
    SDL_MESSAGEBOX_BUTTON_ESCAPEKEY_DEFAULT :: ESCAPEKEY_DEFAULT;
}

SDL_MessageBoxButtonData :: struct {
    flags:    Uint32 #align 4;
    buttonid: s32 #align 4;
    text:     *s8 #align 8;
}

SDL_MessageBoxColor :: struct {
    r: Uint8;
    g: Uint8;
    b: Uint8;
}

SDL_MessageBoxColorType :: enum u32 {
    BACKGROUND        :: 0;
    TEXT              :: 1;
    BUTTON_BORDER     :: 2;
    BUTTON_BACKGROUND :: 3;
    BUTTON_SELECTED   :: 4;
    MAX               :: 5;

    SDL_MESSAGEBOX_COLOR_BACKGROUND        :: BACKGROUND;
    SDL_MESSAGEBOX_COLOR_TEXT              :: TEXT;
    SDL_MESSAGEBOX_COLOR_BUTTON_BORDER     :: BUTTON_BORDER;
    SDL_MESSAGEBOX_COLOR_BUTTON_BACKGROUND :: BUTTON_BACKGROUND;
    SDL_MESSAGEBOX_COLOR_BUTTON_SELECTED   :: BUTTON_SELECTED;
    SDL_MESSAGEBOX_COLOR_MAX               :: MAX;
}

SDL_MessageBoxColorScheme :: struct {
    colors: [5] SDL_MessageBoxColor;
}

SDL_MessageBoxData :: struct {
    flags:       Uint32 #align 4;
    window:      *SDL_Window #align 8;
    title:       *s8 #align 8;
    message:     *s8 #align 8;

    numbuttons:  s32 #align 4;
    buttons:     *SDL_MessageBoxButtonData #align 8;

    colorScheme: *SDL_MessageBoxColorScheme #align 8;
}

SDL_ShowMessageBox :: (messageboxdata: *SDL_MessageBoxData, buttonid: *s32) -> s32 #foreign libSDL2;

SDL_ShowSimpleMessageBox :: (flags: Uint32, title: *s8, message: *s8, window: *SDL_Window) -> s32 #foreign libSDL2;

SDL_MetalView :: *void;

SDL_Metal_CreateView :: (window: *SDL_Window) -> SDL_MetalView #foreign libSDL2;

SDL_Metal_DestroyView :: (view: SDL_MetalView) #foreign libSDL2;

SDL_Metal_GetLayer :: (view: SDL_MetalView) -> *void #foreign libSDL2;

SDL_Metal_GetDrawableSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

SDL_PowerState :: enum u32 {
    UNKNOWN    :: 0;
    ON_BATTERY :: 1;
    NO_BATTERY :: 2;
    CHARGING   :: 3;
    CHARGED    :: 4;

    SDL_POWERSTATE_UNKNOWN    :: UNKNOWN;
    SDL_POWERSTATE_ON_BATTERY :: ON_BATTERY;
    SDL_POWERSTATE_NO_BATTERY :: NO_BATTERY;
    SDL_POWERSTATE_CHARGING   :: CHARGING;
    SDL_POWERSTATE_CHARGED    :: CHARGED;
}

SDL_GetPowerInfo :: (seconds: *s32, percent: *s32) -> SDL_PowerState #foreign libSDL2;

SDL_RendererFlags :: enum u32 {
    SOFTWARE      :: 1;
    ACCELERATED   :: 2;

    PRESENTVSYNC  :: 4;

    TARGETTEXTURE :: 8;

    SDL_RENDERER_SOFTWARE      :: SOFTWARE;
    SDL_RENDERER_ACCELERATED   :: ACCELERATED;

    SDL_RENDERER_PRESENTVSYNC  :: PRESENTVSYNC;

    SDL_RENDERER_TARGETTEXTURE :: TARGETTEXTURE;
}

SDL_RendererInfo :: struct {
    name:                *s8 #align 8;
    flags:               Uint32 #align 4;
    num_texture_formats: Uint32 #align 4;
    texture_formats:     [16] Uint32 #align 4;
    max_texture_width:   s32 #align 4;
    max_texture_height:  s32 #align 4;
}

SDL_Vertex :: struct {
    position:  SDL_FPoint #align 4;
    color:     SDL_Color;
    tex_coord: SDL_FPoint #align 4;
}

SDL_ScaleMode :: enum u32 {
    Nearest :: 0;
    Linear  :: 1;
    Best    :: 2;

    SDL_ScaleModeNearest :: Nearest;
    SDL_ScaleModeLinear  :: Linear;
    SDL_ScaleModeBest    :: Best;
}

SDL_TextureAccess :: enum u32 {
    STATIC    :: 0;
    STREAMING :: 1;
    TARGET    :: 2;

    SDL_TEXTUREACCESS_STATIC    :: STATIC;
    SDL_TEXTUREACCESS_STREAMING :: STREAMING;
    SDL_TEXTUREACCESS_TARGET    :: TARGET;
}

SDL_TextureModulate :: enum u32 {
    NONE  :: 0;
    COLOR :: 1;
    ALPHA :: 2;

    SDL_TEXTUREMODULATE_NONE  :: NONE;
    SDL_TEXTUREMODULATE_COLOR :: COLOR;
    SDL_TEXTUREMODULATE_ALPHA :: ALPHA;
}

SDL_RendererFlip :: enum u32 {
    NONE       :: 0;
    HORIZONTAL :: 1;
    VERTICAL   :: 2;

    SDL_FLIP_NONE       :: NONE;
    SDL_FLIP_HORIZONTAL :: HORIZONTAL;
    SDL_FLIP_VERTICAL   :: VERTICAL;
}

SDL_Renderer :: struct {}

SDL_Texture :: struct {}

SDL_GetNumRenderDrivers :: () -> s32 #foreign libSDL2;

SDL_GetRenderDriverInfo :: (index: s32, info: *SDL_RendererInfo) -> s32 #foreign libSDL2;

SDL_CreateWindowAndRenderer :: (width: s32, height: s32, window_flags: Uint32, window: **SDL_Window, renderer: **SDL_Renderer) -> s32 #foreign libSDL2;

SDL_CreateRenderer :: (window: *SDL_Window, index: s32, flags: Uint32) -> *SDL_Renderer #foreign libSDL2;

SDL_CreateSoftwareRenderer :: (surface: *SDL_Surface) -> *SDL_Renderer #foreign libSDL2;

SDL_GetRenderer :: (window: *SDL_Window) -> *SDL_Renderer #foreign libSDL2;

SDL_RenderGetWindow :: (renderer: *SDL_Renderer) -> *SDL_Window #foreign libSDL2;

SDL_GetRendererInfo :: (renderer: *SDL_Renderer, info: *SDL_RendererInfo) -> s32 #foreign libSDL2;

SDL_GetRendererOutputSize :: (renderer: *SDL_Renderer, w: *s32, h: *s32) -> s32 #foreign libSDL2;

SDL_CreateTexture :: (renderer: *SDL_Renderer, format: Uint32, access: s32, w: s32, h: s32) -> *SDL_Texture #foreign libSDL2;

SDL_CreateTextureFromSurface :: (renderer: *SDL_Renderer, surface: *SDL_Surface) -> *SDL_Texture #foreign libSDL2;

SDL_QueryTexture :: (texture: *SDL_Texture, format: *Uint32, access: *s32, w: *s32, h: *s32) -> s32 #foreign libSDL2;

SDL_SetTextureColorMod :: (texture: *SDL_Texture, r: Uint8, g: Uint8, b: Uint8) -> s32 #foreign libSDL2;

SDL_GetTextureColorMod :: (texture: *SDL_Texture, r: *Uint8, g: *Uint8, b: *Uint8) -> s32 #foreign libSDL2;

SDL_SetTextureAlphaMod :: (texture: *SDL_Texture, alpha: Uint8) -> s32 #foreign libSDL2;

SDL_GetTextureAlphaMod :: (texture: *SDL_Texture, alpha: *Uint8) -> s32 #foreign libSDL2;

SDL_SetTextureBlendMode :: (texture: *SDL_Texture, blendMode: SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_GetTextureBlendMode :: (texture: *SDL_Texture, blendMode: *SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_SetTextureScaleMode :: (texture: *SDL_Texture, scaleMode: SDL_ScaleMode) -> s32 #foreign libSDL2;

SDL_GetTextureScaleMode :: (texture: *SDL_Texture, scaleMode: *SDL_ScaleMode) -> s32 #foreign libSDL2;

SDL_SetTextureUserData :: (texture: *SDL_Texture, userdata: *void) -> s32 #foreign libSDL2;

SDL_GetTextureUserData :: (texture: *SDL_Texture) -> *void #foreign libSDL2;

SDL_UpdateTexture :: (texture: *SDL_Texture, rect: *SDL_Rect, pixels: *void, pitch: s32) -> s32 #foreign libSDL2;

SDL_UpdateYUVTexture :: (texture: *SDL_Texture, rect: *SDL_Rect, Yplane: *Uint8, Ypitch: s32, Uplane: *Uint8, Upitch: s32, Vplane: *Uint8, Vpitch: s32) -> s32 #foreign libSDL2;

SDL_UpdateNVTexture :: (texture: *SDL_Texture, rect: *SDL_Rect, Yplane: *Uint8, Ypitch: s32, UVplane: *Uint8, UVpitch: s32) -> s32 #foreign libSDL2;

SDL_LockTexture :: (texture: *SDL_Texture, rect: *SDL_Rect, pixels: **void, pitch: *s32) -> s32 #foreign libSDL2;

SDL_LockTextureToSurface :: (texture: *SDL_Texture, rect: *SDL_Rect, surface: **SDL_Surface) -> s32 #foreign libSDL2;

SDL_UnlockTexture :: (texture: *SDL_Texture) #foreign libSDL2;

SDL_RenderTargetSupported :: (renderer: *SDL_Renderer) -> SDL_bool #foreign libSDL2;

SDL_SetRenderTarget :: (renderer: *SDL_Renderer, texture: *SDL_Texture) -> s32 #foreign libSDL2;

SDL_GetRenderTarget :: (renderer: *SDL_Renderer) -> *SDL_Texture #foreign libSDL2;

SDL_RenderSetLogicalSize :: (renderer: *SDL_Renderer, w: s32, h: s32) -> s32 #foreign libSDL2;

SDL_RenderGetLogicalSize :: (renderer: *SDL_Renderer, w: *s32, h: *s32) #foreign libSDL2;

SDL_RenderSetIntegerScale :: (renderer: *SDL_Renderer, enable: SDL_bool) -> s32 #foreign libSDL2;

SDL_RenderGetIntegerScale :: (renderer: *SDL_Renderer) -> SDL_bool #foreign libSDL2;

SDL_RenderSetViewport :: (renderer: *SDL_Renderer, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_RenderGetViewport :: (renderer: *SDL_Renderer, rect: *SDL_Rect) #foreign libSDL2;

SDL_RenderSetClipRect :: (renderer: *SDL_Renderer, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_RenderGetClipRect :: (renderer: *SDL_Renderer, rect: *SDL_Rect) #foreign libSDL2;

SDL_RenderIsClipEnabled :: (renderer: *SDL_Renderer) -> SDL_bool #foreign libSDL2;

SDL_RenderSetScale :: (renderer: *SDL_Renderer, scaleX: float32, scaleY: float32) -> s32 #foreign libSDL2;

SDL_RenderGetScale :: (renderer: *SDL_Renderer, scaleX: *float32, scaleY: *float32) #foreign libSDL2;

SDL_RenderWindowToLogical :: (renderer: *SDL_Renderer, windowX: s32, windowY: s32, logicalX: *float32, logicalY: *float32) #foreign libSDL2;

SDL_RenderLogicalToWindow :: (renderer: *SDL_Renderer, logicalX: float32, logicalY: float32, windowX: *s32, windowY: *s32) #foreign libSDL2;

SDL_SetRenderDrawColor :: (renderer: *SDL_Renderer, r: Uint8, g: Uint8, b: Uint8, a: Uint8) -> s32 #foreign libSDL2;

SDL_GetRenderDrawColor :: (renderer: *SDL_Renderer, r: *Uint8, g: *Uint8, b: *Uint8, a: *Uint8) -> s32 #foreign libSDL2;

SDL_SetRenderDrawBlendMode :: (renderer: *SDL_Renderer, blendMode: SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_GetRenderDrawBlendMode :: (renderer: *SDL_Renderer, blendMode: *SDL_BlendMode) -> s32 #foreign libSDL2;

SDL_RenderClear :: (renderer: *SDL_Renderer) -> s32 #foreign libSDL2;

SDL_RenderDrawPoint :: (renderer: *SDL_Renderer, x: s32, y: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawPoints :: (renderer: *SDL_Renderer, points: *SDL_Point, count: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawLine :: (renderer: *SDL_Renderer, x1: s32, y1: s32, x2: s32, y2: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawLines :: (renderer: *SDL_Renderer, points: *SDL_Point, count: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawRect :: (renderer: *SDL_Renderer, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_RenderDrawRects :: (renderer: *SDL_Renderer, rects: *SDL_Rect, count: s32) -> s32 #foreign libSDL2;

SDL_RenderFillRect :: (renderer: *SDL_Renderer, rect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_RenderFillRects :: (renderer: *SDL_Renderer, rects: *SDL_Rect, count: s32) -> s32 #foreign libSDL2;

SDL_RenderCopy :: (renderer: *SDL_Renderer, texture: *SDL_Texture, srcrect: *SDL_Rect, dstrect: *SDL_Rect) -> s32 #foreign libSDL2;

SDL_RenderCopyEx :: (renderer: *SDL_Renderer, texture: *SDL_Texture, srcrect: *SDL_Rect, dstrect: *SDL_Rect, angle: float64, center: *SDL_Point, flip: SDL_RendererFlip) -> s32 #foreign libSDL2;

SDL_RenderDrawPointF :: (renderer: *SDL_Renderer, x: float32, y: float32) -> s32 #foreign libSDL2;

SDL_RenderDrawPointsF :: (renderer: *SDL_Renderer, points: *SDL_FPoint, count: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawLineF :: (renderer: *SDL_Renderer, x1: float32, y1: float32, x2: float32, y2: float32) -> s32 #foreign libSDL2;

SDL_RenderDrawLinesF :: (renderer: *SDL_Renderer, points: *SDL_FPoint, count: s32) -> s32 #foreign libSDL2;

SDL_RenderDrawRectF :: (renderer: *SDL_Renderer, rect: *SDL_FRect) -> s32 #foreign libSDL2;

SDL_RenderDrawRectsF :: (renderer: *SDL_Renderer, rects: *SDL_FRect, count: s32) -> s32 #foreign libSDL2;

SDL_RenderFillRectF :: (renderer: *SDL_Renderer, rect: *SDL_FRect) -> s32 #foreign libSDL2;

SDL_RenderFillRectsF :: (renderer: *SDL_Renderer, rects: *SDL_FRect, count: s32) -> s32 #foreign libSDL2;

SDL_RenderCopyF :: (renderer: *SDL_Renderer, texture: *SDL_Texture, srcrect: *SDL_Rect, dstrect: *SDL_FRect) -> s32 #foreign libSDL2;

SDL_RenderCopyExF :: (renderer: *SDL_Renderer, texture: *SDL_Texture, srcrect: *SDL_Rect, dstrect: *SDL_FRect, angle: float64, center: *SDL_FPoint, flip: SDL_RendererFlip) -> s32 #foreign libSDL2;

SDL_RenderGeometry :: (renderer: *SDL_Renderer, texture: *SDL_Texture, vertices: *SDL_Vertex, num_vertices: s32, indices: *s32, num_indices: s32) -> s32 #foreign libSDL2;

SDL_RenderGeometryRaw :: (renderer: *SDL_Renderer, texture: *SDL_Texture, xy: *float32, xy_stride: s32, color: *SDL_Color, color_stride: s32, uv: *float32, uv_stride: s32, num_vertices: s32, indices: *void, num_indices: s32, size_indices: s32) -> s32 #foreign libSDL2;

SDL_RenderReadPixels :: (renderer: *SDL_Renderer, rect: *SDL_Rect, format: Uint32, pixels: *void, pitch: s32) -> s32 #foreign libSDL2;

SDL_RenderPresent :: (renderer: *SDL_Renderer) #foreign libSDL2;

SDL_DestroyTexture :: (texture: *SDL_Texture) #foreign libSDL2;

SDL_DestroyRenderer :: (renderer: *SDL_Renderer) #foreign libSDL2;

SDL_RenderFlush :: (renderer: *SDL_Renderer) -> s32 #foreign libSDL2;

SDL_GL_BindTexture :: (texture: *SDL_Texture, texw: *float32, texh: *float32) -> s32 #foreign libSDL2;

SDL_GL_UnbindTexture :: (texture: *SDL_Texture) -> s32 #foreign libSDL2;

SDL_RenderGetMetalLayer :: (renderer: *SDL_Renderer) -> *void #foreign libSDL2;

SDL_RenderGetMetalCommandEncoder :: (renderer: *SDL_Renderer) -> *void #foreign libSDL2;

SDL_RenderSetVSync :: (renderer: *SDL_Renderer, vsync: s32) -> s32 #foreign libSDL2;

SDL_CreateShapedWindow :: (title: *s8, x: u32, y: u32, w: u32, h: u32, flags: Uint32) -> *SDL_Window #foreign libSDL2;

SDL_IsShapedWindow :: (window: *SDL_Window) -> SDL_bool #foreign libSDL2;

WindowShapeMode :: enum u32 {
    ShapeModeDefault              :: 0;

    ShapeModeBinarizeAlpha        :: 1;

    ShapeModeReverseBinarizeAlpha :: 2;

    ShapeModeColorKey             :: 3;
}

SDL_WindowShapeParams :: union {
    binarizationCutoff: Uint8;
    colorKey:           SDL_Color;
}

SDL_WindowShapeMode :: struct {
    mode:       WindowShapeMode #align 4;

    parameters: SDL_WindowShapeParams;
}

SDL_SetWindowShape :: (window: *SDL_Window, shape: *SDL_Surface, shape_mode: *SDL_WindowShapeMode) -> s32 #foreign libSDL2;

SDL_GetShapedWindowMode :: (window: *SDL_Window, shape_mode: *SDL_WindowShapeMode) -> s32 #foreign libSDL2;

#if OS == .LINUX {
SDL_LinuxSetThreadPriority :: (threadID: Sint64, priority: s32) -> s32 #foreign libSDL2;

SDL_LinuxSetThreadPriorityAndPolicy :: (threadID: Sint64, sdlPriority: s32, schedPolicy: s32) -> s32 #foreign libSDL2;
}

SDL_IsTablet :: () -> SDL_bool #foreign libSDL2;

SDL_OnApplicationWillTerminate :: () #foreign libSDL2;
SDL_OnApplicationDidReceiveMemoryWarning :: () #foreign libSDL2;
SDL_OnApplicationWillResignActive :: () #foreign libSDL2;
SDL_OnApplicationDidEnterBackground :: () #foreign libSDL2;
SDL_OnApplicationWillEnterForeground :: () #foreign libSDL2;
SDL_OnApplicationDidBecomeActive :: () #foreign libSDL2;

SDL_GetTicks :: () -> Uint32 #foreign libSDL2;

SDL_GetTicks64 :: () -> Uint64 #foreign libSDL2;

SDL_GetPerformanceCounter :: () -> Uint64 #foreign libSDL2;

SDL_GetPerformanceFrequency :: () -> Uint64 #foreign libSDL2;

SDL_Delay :: (ms: Uint32) #foreign libSDL2;

SDL_TimerCallback :: #type (interval: Uint32, param: *void) -> Uint32 #c_call;

SDL_TimerID :: s32;

SDL_AddTimer :: (interval: Uint32, callback: SDL_TimerCallback, param: *void) -> SDL_TimerID #foreign libSDL2;

SDL_RemoveTimer :: (id: SDL_TimerID) -> SDL_bool #foreign libSDL2;

SDL_version :: struct {
    major: Uint8;
    minor: Uint8;
    patch: Uint8;
}

SDL_GetVersion :: (ver: *SDL_version) #foreign libSDL2;

SDL_GetRevision :: () -> *s8 #foreign libSDL2;

SDL_GetRevisionNumber :: () -> s32 #foreign libSDL2;

SDL_Locale :: struct {
    language: *s8 #align 8;
    country:  *s8 #align 8;
}

SDL_GetPreferredLocales :: () -> *SDL_Locale #foreign libSDL2;

SDL_OpenURL :: (url: *s8) -> s32 #foreign libSDL2;

SDL_Init :: (flags: Uint32) -> s32 #foreign libSDL2;

SDL_InitSubSystem :: (flags: Uint32) -> s32 #foreign libSDL2;

SDL_QuitSubSystem :: (flags: Uint32) #foreign libSDL2;

SDL_WasInit :: (flags: Uint32) -> Uint32 #foreign libSDL2;

SDL_Quit :: () #foreign libSDL2;

VkInstance_T :: struct {}
VkInstance :: *VkInstance_T;
VkSurfaceKHR_T :: struct {}
VkSurfaceKHR :: *VkSurfaceKHR_T;

SDL_vulkanInstance :: VkInstance;
SDL_vulkanSurface :: VkSurfaceKHR;

SDL_Vulkan_LoadLibrary :: (path: *s8) -> s32 #foreign libSDL2;

SDL_Vulkan_GetVkGetInstanceProcAddr :: () -> *void #foreign libSDL2;

SDL_Vulkan_UnloadLibrary :: () #foreign libSDL2;

SDL_Vulkan_GetInstanceExtensions :: (window: *SDL_Window, pCount: *u32, pNames: **s8) -> SDL_bool #foreign libSDL2;

SDL_Vulkan_CreateSurface :: (window: *SDL_Window, instance: VkInstance, surface: *VkSurfaceKHR) -> SDL_bool #foreign libSDL2;

SDL_Vulkan_GetDrawableSize :: (window: *SDL_Window, w: *s32, h: *s32) #foreign libSDL2;

#if OS == .LINUX {
wl_display :: struct {}
wl_surface :: struct {}

wl_egl_window :: struct {}
xdg_surface :: struct {}
xdg_toplevel :: struct {}
xdg_popup :: struct {}
xdg_positioner :: struct {}

XID :: u64;

Mask :: u64;

Atom :: u64;

VisualID :: u64;
Time :: u64;

Window :: XID;
Drawable :: XID;

Font :: XID;

Pixmap :: XID;
Cursor :: XID;
Colormap :: XID;
GContext :: XID;
KeySym :: XID;

KeyCode :: u8;

XPointer :: *s8;

_XExtData :: struct {
    number:       s32 #align 4;
    next:         *_XExtData #align 8;
    free_private: #type (extension: *_XExtData) -> s32 #c_call #align 8;
    private_data: XPointer #align 8;
}

XExtData :: _XExtData;

XExtCodes :: struct {
    extension:    s32 #align 4;
    major_opcode: s32 #align 4;
    first_event:  s32 #align 4;
    first_error:  s32 #align 4;
}

XPixmapFormatValues :: struct {
    depth:          s32 #align 4;
    bits_per_pixel: s32 #align 4;
    scanline_pad:   s32 #align 4;
}

XGCValues :: struct {
    function:           s32 #align 4;
    plane_mask:         u64 #align 8;
    foreground:         u64 #align 8;
    background:         u64 #align 8;
    line_width:         s32 #align 4;
    line_style:         s32 #align 4;
    cap_style:          s32 #align 4;

    join_style:         s32 #align 4;
    fill_style:         s32 #align 4;

    fill_rule:          s32 #align 4;
    arc_mode:           s32 #align 4;
    tile:               Pixmap #align 8;
    stipple:            Pixmap #align 8;
    ts_x_origin:        s32 #align 4;
    ts_y_origin:        s32 #align 4;
    font:               Font #align 8;
    subwindow_mode:     s32 #align 4;
    graphics_exposures: s32 #align 4;
    clip_x_origin:      s32 #align 4;
    clip_y_origin:      s32 #align 4;
    clip_mask:          Pixmap #align 8;
    dash_offset:        s32 #align 4;
    dashes:             s8;

    #scope_module
    _:                  [0] u8 #align 8; // Force XGCValues alignment to match the C/C++ equivalent
    #scope_export
}

_XGC :: struct {}
GC :: *_XGC;

Visual :: struct {
    ext_data:     *XExtData #align 8;
    visualid:     VisualID #align 8;

    class:        s32 #align 4;

    red_mask:     u64 #align 8;
    green_mask:   u64 #align 8;
    blue_mask:    u64 #align 8;
    bits_per_rgb: s32 #align 4;
    map_entries:  s32 #align 4;
}

Depth :: struct {
    depth:    s32 #align 4;
    nvisuals: s32 #align 4;
    visuals:  *Visual #align 8;
}

_XDisplay :: struct {}

Screen :: struct {
    ext_data:        *XExtData #align 8;
    display:         *_XDisplay #align 8;
    root:            Window #align 8;
    width:           s32 #align 4;
    height:          s32 #align 4;
    mwidth:          s32 #align 4;
    mheight:         s32 #align 4;
    ndepths:         s32 #align 4;
    depths:          *Depth #align 8;
    root_depth:      s32 #align 4;
    root_visual:     *Visual #align 8;
    default_gc:      GC #align 8;
    cmap:            Colormap #align 8;
    white_pixel:     u64 #align 8;
    black_pixel:     u64 #align 8;
    max_maps:        s32 #align 4;
    min_maps:        s32 #align 4;
    backing_store:   s32 #align 4;
    save_unders:     s32 #align 4;
    root_input_mask: s64 #align 8;
}

ScreenFormat :: struct {
    ext_data:       *XExtData #align 8;
    depth:          s32 #align 4;
    bits_per_pixel: s32 #align 4;
    scanline_pad:   s32 #align 4;

    #scope_module
    _:              [0] u8 #align 8; // Force ScreenFormat alignment to match the C/C++ equivalent
    #scope_export
}

XSetWindowAttributes :: struct {
    background_pixmap:     Pixmap #align 8;
    background_pixel:      u64 #align 8;
    border_pixmap:         Pixmap #align 8;
    border_pixel:          u64 #align 8;
    bit_gravity:           s32 #align 4;
    win_gravity:           s32 #align 4;
    backing_store:         s32 #align 4;
    backing_planes:        u64 #align 8;
    backing_pixel:         u64 #align 8;
    save_under:            s32 #align 4;
    event_mask:            s64 #align 8;
    do_not_propagate_mask: s64 #align 8;
    override_redirect:     s32 #align 4;
    colormap:              Colormap #align 8;
    cursor:                Cursor #align 8;
}

XWindowAttributes :: struct {
    x:                     s32 #align 4;
    y:                     s32 #align 4;
    width:                 s32 #align 4;
    height:                s32 #align 4;
    border_width:          s32 #align 4;
    depth:                 s32 #align 4;
    visual:                *Visual #align 8;
    root:                  Window #align 8;

    class:                 s32 #align 4;

    bit_gravity:           s32 #align 4;
    win_gravity:           s32 #align 4;
    backing_store:         s32 #align 4;
    backing_planes:        u64 #align 8;
    backing_pixel:         u64 #align 8;
    save_under:            s32 #align 4;
    colormap:              Colormap #align 8;
    map_installed:         s32 #align 4;
    map_state:             s32 #align 4;
    all_event_masks:       s64 #align 8;
    your_event_mask:       s64 #align 8;
    do_not_propagate_mask: s64 #align 8;
    override_redirect:     s32 #align 4;
    screen:                *Screen #align 8;
}

XHostAddress :: struct {
    family:  s32 #align 4;
    length:  s32 #align 4;
    address: *s8 #align 8;
}

XServerInterpretedAddress :: struct {
    typelength:  s32 #align 4;
    valuelength: s32 #align 4;
    type:        *s8 #align 8;
    value:       *s8 #align 8;
}

funcs :: struct {
    create_image:  #type (unknown0: *_XDisplay, unknown1: *Visual, unknown2: u32, unknown3: s32, unknown4: s32, unknown5: *s8, unknown6: u32, unknown7: u32, unknown8: s32, unknown9: s32) -> *_XImage #c_call #align 8;
    destroy_image: #type (unknown0: *_XImage) -> s32 #c_call #align 8;
    get_pixel:     #type (unknown0: *_XImage, unknown1: s32, unknown2: s32) -> u64 #c_call #align 8;
    put_pixel:     #type (unknown0: *_XImage, unknown1: s32, unknown2: s32, unknown3: u64) -> s32 #c_call #align 8;
    sub_image:     #type (unknown0: *_XImage, unknown1: s32, unknown2: s32, unknown3: u32, unknown4: u32) -> *_XImage #c_call #align 8;
    add_pixel:     #type (unknown0: *_XImage, unknown1: s64) -> s32 #c_call #align 8;
}

_XImage :: struct {
    width:            s32 #align 4;
    height:           s32 #align 4;
    xoffset:          s32 #align 4;
    format:           s32 #align 4;
    data:             *s8 #align 8;
    byte_order:       s32 #align 4;
    bitmap_unit:      s32 #align 4;
    bitmap_bit_order: s32 #align 4;
    bitmap_pad:       s32 #align 4;
    depth:            s32 #align 4;
    bytes_per_line:   s32 #align 4;
    bits_per_pixel:   s32 #align 4;
    red_mask:         u64 #align 8;
    green_mask:       u64 #align 8;
    blue_mask:        u64 #align 8;
    obdata:           XPointer #align 8;
    f:                funcs #align 8;
}

XImage :: _XImage;

XWindowChanges :: struct {
    x:            s32 #align 4;
    y:            s32 #align 4;
    width:        s32 #align 4;
    height:       s32 #align 4;
    border_width: s32 #align 4;
    sibling:      Window #align 8;
    stack_mode:   s32 #align 4;

    #scope_module
    _:            [0] u8 #align 8; // Force XWindowChanges alignment to match the C/C++ equivalent
    #scope_export
}

XColor :: struct {
    pixel: u64 #align 8;
    red:   u16 #align 2;
    green: u16 #align 2;
    blue:  u16 #align 2;
    flags: s8;
    pad:   s8;
}

XSegment :: struct {
    x1: s16 #align 2;
    y1: s16 #align 2;
    x2: s16 #align 2;
    y2: s16 #align 2;
}

XPoint :: struct {
    x: s16 #align 2;
    y: s16 #align 2;
}

XRectangle :: struct {
    x:      s16 #align 2;
    y:      s16 #align 2;
    width:  u16 #align 2;
    height: u16 #align 2;
}

XArc :: struct {
    x:      s16 #align 2;
    y:      s16 #align 2;
    width:  u16 #align 2;
    height: u16 #align 2;
    angle1: s16 #align 2;
    angle2: s16 #align 2;
}

XKeyboardControl :: struct {
    key_click_percent: s32 #align 4;
    bell_percent:      s32 #align 4;
    bell_pitch:        s32 #align 4;
    bell_duration:     s32 #align 4;
    led:               s32 #align 4;
    led_mode:          s32 #align 4;
    key:               s32 #align 4;
    auto_repeat_mode:  s32 #align 4;
}

XKeyboardState :: struct {
    key_click_percent:  s32 #align 4;
    bell_percent:       s32 #align 4;
    bell_pitch:         u32 #align 4;
    bell_duration:      u32 #align 4;
    led_mask:           u64 #align 8;
    global_auto_repeat: s32 #align 4;
    auto_repeats:       [32] s8;

    #scope_module
    _:                  [0] u8 #align 8; // Force XKeyboardState alignment to match the C/C++ equivalent
    #scope_export
}

XTimeCoord :: struct {
    time: Time #align 8;
    x:    s16 #align 2;
    y:    s16 #align 2;

    #scope_module
    _:    [0] u8 #align 8; // Force XTimeCoord alignment to match the C/C++ equivalent
    #scope_export
}

XModifierKeymap :: struct {
    max_keypermod: s32 #align 4;
    modifiermap:   *KeyCode #align 8;
}

Display :: _XDisplay;

_XPrivate :: struct {}
_XrmHashBucketRec :: struct {}

_XPrivDisplay :: *struct {
    ext_data:            *XExtData #align 8;
    private1:            *_XPrivate #align 8;
    fd:                  s32 #align 4;
    private2:            s32 #align 4;
    proto_major_version: s32 #align 4;
    proto_minor_version: s32 #align 4;
    vendor:              *s8 #align 8;
    private3:            XID #align 8;
    private4:            XID #align 8;
    private5:            XID #align 8;
    private6:            s32 #align 4;
    resource_alloc:      #type (unknown0: *_XDisplay) -> XID #c_call #align 8;
    byte_order:          s32 #align 4;
    bitmap_unit:         s32 #align 4;
    bitmap_pad:          s32 #align 4;
    bitmap_bit_order:    s32 #align 4;
    nformats:            s32 #align 4;
    pixmap_format:       *ScreenFormat #align 8;
    private8:            s32 #align 4;
    release:             s32 #align 4;
    private9:            *_XPrivate #align 8;
    private10:           *_XPrivate #align 8;
    qlen:                s32 #align 4;
    last_request_read:   u64 #align 8;
    request:             u64 #align 8;
    private11:           XPointer #align 8;
    private12:           XPointer #align 8;
    private13:           XPointer #align 8;
    private14:           XPointer #align 8;
    max_request_size:    u32 #align 4;
    db:                  *_XrmHashBucketRec #align 8;
    private15:           #type (unknown0: *_XDisplay) -> s32 #c_call #align 8;
    display_name:        *s8 #align 8;
    default_screen:      s32 #align 4;
    nscreens:            s32 #align 4;
    screens:             *Screen #align 8;
    motion_buffer:       u64 #align 8;
    private16:           u64 #align 8;
    min_keycode:         s32 #align 4;
    max_keycode:         s32 #align 4;
    private17:           XPointer #align 8;
    private18:           XPointer #align 8;
    private19:           s32 #align 4;
    xdefaults:           *s8 #align 8;
};

XKeyEvent :: struct {
    type:        s32 #align 4;
    serial:      u64 #align 8;
    send_event:  s32 #align 4;
    display:     *Display #align 8;
    window:      Window #align 8;
    root:        Window #align 8;
    subwindow:   Window #align 8;
    time:        Time #align 8;
    x:           s32 #align 4;
    y:           s32 #align 4;
    x_root:      s32 #align 4;
    y_root:      s32 #align 4;
    state:       u32 #align 4;
    keycode:     u32 #align 4;
    same_screen: s32 #align 4;

    #scope_module
    _:           [0] u8 #align 8; // Force XKeyEvent alignment to match the C/C++ equivalent
    #scope_export
}

XKeyPressedEvent :: XKeyEvent;
XKeyReleasedEvent :: XKeyEvent;

XButtonEvent :: struct {
    type:        s32 #align 4;
    serial:      u64 #align 8;
    send_event:  s32 #align 4;
    display:     *Display #align 8;
    window:      Window #align 8;
    root:        Window #align 8;
    subwindow:   Window #align 8;
    time:        Time #align 8;
    x:           s32 #align 4;
    y:           s32 #align 4;
    x_root:      s32 #align 4;
    y_root:      s32 #align 4;
    state:       u32 #align 4;
    button:      u32 #align 4;
    same_screen: s32 #align 4;

    #scope_module
    _:           [0] u8 #align 8; // Force XButtonEvent alignment to match the C/C++ equivalent
    #scope_export
}

XButtonPressedEvent :: XButtonEvent;
XButtonReleasedEvent :: XButtonEvent;

XMotionEvent :: struct {
    type:        s32 #align 4;
    serial:      u64 #align 8;
    send_event:  s32 #align 4;
    display:     *Display #align 8;
    window:      Window #align 8;
    root:        Window #align 8;
    subwindow:   Window #align 8;
    time:        Time #align 8;
    x:           s32 #align 4;
    y:           s32 #align 4;
    x_root:      s32 #align 4;
    y_root:      s32 #align 4;
    state:       u32 #align 4;
    is_hint:     s8;
    same_screen: s32 #align 4;

    #scope_module
    _:           [0] u8 #align 8; // Force XMotionEvent alignment to match the C/C++ equivalent
    #scope_export
}

XPointerMovedEvent :: XMotionEvent;

XCrossingEvent :: struct {
    type:        s32 #align 4;
    serial:      u64 #align 8;
    send_event:  s32 #align 4;
    display:     *Display #align 8;
    window:      Window #align 8;
    root:        Window #align 8;
    subwindow:   Window #align 8;
    time:        Time #align 8;
    x:           s32 #align 4;
    y:           s32 #align 4;
    x_root:      s32 #align 4;
    y_root:      s32 #align 4;
    mode:        s32 #align 4;
    detail:      s32 #align 4;

    same_screen: s32 #align 4;
    focus:       s32 #align 4;
    state:       u32 #align 4;

    #scope_module
    _:           [0] u8 #align 8; // Force XCrossingEvent alignment to match the C/C++ equivalent
    #scope_export
}

XEnterWindowEvent :: XCrossingEvent;
XLeaveWindowEvent :: XCrossingEvent;

XFocusChangeEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    mode:       s32 #align 4;

    detail:     s32 #align 4;
}

XFocusInEvent :: XFocusChangeEvent;
XFocusOutEvent :: XFocusChangeEvent;

XKeymapEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    key_vector: [32] s8;
}

XExposeEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    x:          s32 #align 4;
    y:          s32 #align 4;
    width:      s32 #align 4;
    height:     s32 #align 4;
    count:      s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XExposeEvent alignment to match the C/C++ equivalent
    #scope_export
}

XGraphicsExposeEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    drawable:   Drawable #align 8;
    x:          s32 #align 4;
    y:          s32 #align 4;
    width:      s32 #align 4;
    height:     s32 #align 4;
    count:      s32 #align 4;
    major_code: s32 #align 4;
    minor_code: s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XGraphicsExposeEvent alignment to match the C/C++ equivalent
    #scope_export
}

XNoExposeEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    drawable:   Drawable #align 8;
    major_code: s32 #align 4;
    minor_code: s32 #align 4;
}

XVisibilityEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    state:      s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XVisibilityEvent alignment to match the C/C++ equivalent
    #scope_export
}

XCreateWindowEvent :: struct {
    type:              s32 #align 4;
    serial:            u64 #align 8;
    send_event:        s32 #align 4;
    display:           *Display #align 8;
    parent:            Window #align 8;
    window:            Window #align 8;
    x:                 s32 #align 4;
    y:                 s32 #align 4;
    width:             s32 #align 4;
    height:            s32 #align 4;
    border_width:      s32 #align 4;
    override_redirect: s32 #align 4;
}

XDestroyWindowEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    event:      Window #align 8;
    window:     Window #align 8;
}

XUnmapEvent :: struct {
    type:           s32 #align 4;
    serial:         u64 #align 8;
    send_event:     s32 #align 4;
    display:        *Display #align 8;
    event:          Window #align 8;
    window:         Window #align 8;
    from_configure: s32 #align 4;

    #scope_module
    _:              [0] u8 #align 8; // Force XUnmapEvent alignment to match the C/C++ equivalent
    #scope_export
}

XMapEvent :: struct {
    type:              s32 #align 4;
    serial:            u64 #align 8;
    send_event:        s32 #align 4;
    display:           *Display #align 8;
    event:             Window #align 8;
    window:            Window #align 8;
    override_redirect: s32 #align 4;

    #scope_module
    _:                 [0] u8 #align 8; // Force XMapEvent alignment to match the C/C++ equivalent
    #scope_export
}

XMapRequestEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    parent:     Window #align 8;
    window:     Window #align 8;
}

XReparentEvent :: struct {
    type:              s32 #align 4;
    serial:            u64 #align 8;
    send_event:        s32 #align 4;
    display:           *Display #align 8;
    event:             Window #align 8;
    window:            Window #align 8;
    parent:            Window #align 8;
    x:                 s32 #align 4;
    y:                 s32 #align 4;
    override_redirect: s32 #align 4;

    #scope_module
    _:                 [0] u8 #align 8; // Force XReparentEvent alignment to match the C/C++ equivalent
    #scope_export
}

XConfigureEvent :: struct {
    type:              s32 #align 4;
    serial:            u64 #align 8;
    send_event:        s32 #align 4;
    display:           *Display #align 8;
    event:             Window #align 8;
    window:            Window #align 8;
    x:                 s32 #align 4;
    y:                 s32 #align 4;
    width:             s32 #align 4;
    height:            s32 #align 4;
    border_width:      s32 #align 4;
    above:             Window #align 8;
    override_redirect: s32 #align 4;

    #scope_module
    _:                 [0] u8 #align 8; // Force XConfigureEvent alignment to match the C/C++ equivalent
    #scope_export
}

XGravityEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    event:      Window #align 8;
    window:     Window #align 8;
    x:          s32 #align 4;
    y:          s32 #align 4;
}

XResizeRequestEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    width:      s32 #align 4;
    height:     s32 #align 4;
}

XConfigureRequestEvent :: struct {
    type:         s32 #align 4;
    serial:       u64 #align 8;
    send_event:   s32 #align 4;
    display:      *Display #align 8;
    parent:       Window #align 8;
    window:       Window #align 8;
    x:            s32 #align 4;
    y:            s32 #align 4;
    width:        s32 #align 4;
    height:       s32 #align 4;
    border_width: s32 #align 4;
    above:        Window #align 8;
    detail:       s32 #align 4;
    value_mask:   u64 #align 8;
}

XCirculateEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    event:      Window #align 8;
    window:     Window #align 8;
    place:      s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XCirculateEvent alignment to match the C/C++ equivalent
    #scope_export
}

XCirculateRequestEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    parent:     Window #align 8;
    window:     Window #align 8;
    place:      s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XCirculateRequestEvent alignment to match the C/C++ equivalent
    #scope_export
}

XPropertyEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    atom:       Atom #align 8;
    time:       Time #align 8;
    state:      s32 #align 4;

    #scope_module
    _:          [0] u8 #align 8; // Force XPropertyEvent alignment to match the C/C++ equivalent
    #scope_export
}

XSelectionClearEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    selection:  Atom #align 8;
    time:       Time #align 8;
}

XSelectionRequestEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    owner:      Window #align 8;
    requestor:  Window #align 8;
    selection:  Atom #align 8;
    target:     Atom #align 8;
    property:   Atom #align 8;
    time:       Time #align 8;
}

XSelectionEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    requestor:  Window #align 8;
    selection:  Atom #align 8;
    target:     Atom #align 8;
    property:   Atom #align 8;
    time:       Time #align 8;
}

XColormapEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
    colormap:   Colormap #align 8;

    new:        s32 #align 4;

    state:      s32 #align 4;
}

XClientMessageEvent :: struct {
    type:         s32 #align 4;
    serial:       u64 #align 8;
    send_event:   s32 #align 4;
    display:      *Display #align 8;
    window:       Window #align 8;
    message_type: Atom #align 8;
    format:       s32 #align 4;
    data:         union {
        b: [20] s8;
        s: [10] s16 #align 2;
        l: [5] s64 #align 8;
    };
}

XMappingEvent :: struct {
    type:          s32 #align 4;
    serial:        u64 #align 8;
    send_event:    s32 #align 4;
    display:       *Display #align 8;
    window:        Window #align 8;
    request:       s32 #align 4;

    first_keycode: s32 #align 4;
    count:         s32 #align 4;

    #scope_module
    _:             [0] u8 #align 8; // Force XMappingEvent alignment to match the C/C++ equivalent
    #scope_export
}

XErrorEvent :: struct {
    type:         s32 #align 4;
    display:      *Display #align 8;
    resourceid:   XID #align 8;
    serial:       u64 #align 8;
    error_code:   u8;
    request_code: u8;
    minor_code:   u8;

    #scope_module
    _:            [0] u8 #align 8; // Force XErrorEvent alignment to match the C/C++ equivalent
    #scope_export
}

XAnyEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    window:     Window #align 8;
}

XGenericEvent :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    extension:  s32 #align 4;
    evtype:     s32 #align 4;
}

XGenericEventCookie :: struct {
    type:       s32 #align 4;
    serial:     u64 #align 8;
    send_event: s32 #align 4;
    display:    *Display #align 8;
    extension:  s32 #align 4;
    evtype:     s32 #align 4;
    cookie:     u32 #align 4;
    data:       *void #align 8;
}

_XEvent :: union {
    type:              s32 #align 4;
    xany:              XAnyEvent #align 8;
    xkey:              XKeyEvent #align 8;
    xbutton:           XButtonEvent #align 8;
    xmotion:           XMotionEvent #align 8;
    xcrossing:         XCrossingEvent #align 8;
    xfocus:            XFocusChangeEvent #align 8;
    xexpose:           XExposeEvent #align 8;
    xgraphicsexpose:   XGraphicsExposeEvent #align 8;
    xnoexpose:         XNoExposeEvent #align 8;
    xvisibility:       XVisibilityEvent #align 8;
    xcreatewindow:     XCreateWindowEvent #align 8;
    xdestroywindow:    XDestroyWindowEvent #align 8;
    xunmap:            XUnmapEvent #align 8;
    xmap:              XMapEvent #align 8;
    xmaprequest:       XMapRequestEvent #align 8;
    xreparent:         XReparentEvent #align 8;
    xconfigure:        XConfigureEvent #align 8;
    xgravity:          XGravityEvent #align 8;
    xresizerequest:    XResizeRequestEvent #align 8;
    xconfigurerequest: XConfigureRequestEvent #align 8;
    xcirculate:        XCirculateEvent #align 8;
    xcirculaterequest: XCirculateRequestEvent #align 8;
    xproperty:         XPropertyEvent #align 8;
    xselectionclear:   XSelectionClearEvent #align 8;
    xselectionrequest: XSelectionRequestEvent #align 8;
    xselection:        XSelectionEvent #align 8;
    xcolormap:         XColormapEvent #align 8;
    xclient:           XClientMessageEvent #align 8;
    xmapping:          XMappingEvent #align 8;
    xerror:            XErrorEvent #align 8;
    xkeymap:           XKeymapEvent #align 8;
    xgeneric:          XGenericEvent #align 8;
    xcookie:           XGenericEventCookie #align 8;
    pad:               [24] s64 #align 8;
}

XEvent :: _XEvent;

XCharStruct :: struct {
    lbearing:   s16 #align 2;
    rbearing:   s16 #align 2;
    width:      s16 #align 2;
    ascent:     s16 #align 2;
    descent:    s16 #align 2;
    attributes: u16 #align 2;
}

XFontProp :: struct {
    name:   Atom #align 8;
    card32: u64 #align 8;
}

XFontStruct :: struct {
    ext_data:          *XExtData #align 8;
    fid:               Font #align 8;
    direction:         u32 #align 4;
    min_char_or_byte2: u32 #align 4;
    max_char_or_byte2: u32 #align 4;
    min_byte1:         u32 #align 4;
    max_byte1:         u32 #align 4;
    all_chars_exist:   s32 #align 4;
    default_char:      u32 #align 4;
    n_properties:      s32 #align 4;
    properties:        *XFontProp #align 8;
    min_bounds:        XCharStruct #align 2;
    max_bounds:        XCharStruct #align 2;
    per_char:          *XCharStruct #align 8;
    ascent:            s32 #align 4;
    descent:           s32 #align 4;
}

XTextItem :: struct {
    chars:  *s8 #align 8;
    nchars: s32 #align 4;
    delta:  s32 #align 4;
    font:   Font #align 8;
}

XChar2b :: struct {
    byte1: u8;
    byte2: u8;
}

XTextItem16 :: struct {
    chars:  *XChar2b #align 8;
    nchars: s32 #align 4;
    delta:  s32 #align 4;
    font:   Font #align 8;
}

XEDataObject :: union {
    display:       *Display #align 8;
    gc:            GC #align 8;
    visual:        *Visual #align 8;
    screen:        *Screen #align 8;
    pixmap_format: *ScreenFormat #align 8;
    font:          *XFontStruct #align 8;
}

XFontSetExtents :: struct {
    max_ink_extent:     XRectangle #align 2;
    max_logical_extent: XRectangle #align 2;
}

_XOM :: struct {}
XOM :: *_XOM;
_XOC :: struct {}
XOC :: *_XOC;
XFontSet :: *_XOC;

XmbTextItem :: struct {
    chars:    *s8 #align 8;
    nchars:   s32 #align 4;
    delta:    s32 #align 4;
    font_set: XFontSet #align 8;
}

XwcTextItem :: struct {
    chars:    *s32 #align 8;
    nchars:   s32 #align 4;
    delta:    s32 #align 4;
    font_set: XFontSet #align 8;
}

XOMCharSetList :: struct {
    charset_count: s32 #align 4;
    charset_list:  **s8 #align 8;
}

XOrientation :: enum u32 {
    LTR_TTB :: 0;
    RTL_TTB :: 1;
    TTB_LTR :: 2;
    TTB_RTL :: 3;
    Context :: 4;

    XOMOrientation_LTR_TTB :: LTR_TTB;
    XOMOrientation_RTL_TTB :: RTL_TTB;
    XOMOrientation_TTB_LTR :: TTB_LTR;
    XOMOrientation_TTB_RTL :: TTB_RTL;
    XOMOrientation_Context :: Context;
}

XOMOrientation :: struct {
    num_orientation: s32 #align 4;
    orientation:     *XOrientation #align 8;
}

XOMFontInfo :: struct {
    num_font:         s32 #align 4;
    font_struct_list: **XFontStruct #align 8;
    font_name_list:   **s8 #align 8;
}

_XIM :: struct {}
XIM :: *_XIM;
_XIC :: struct {}
XIC :: *_XIC;

XIMProc :: #type (unknown0: XIM, unknown1: XPointer, unknown2: XPointer) -> void #c_call;

XICProc :: #type (unknown0: XIC, unknown1: XPointer, unknown2: XPointer) -> s32 #c_call;

XIDProc :: #type (unknown0: *Display, unknown1: XPointer, unknown2: XPointer) -> void #c_call;

XIMStyle :: u64;

XIMStyles :: struct {
    count_styles:     u16 #align 2;
    supported_styles: *XIMStyle #align 8;
}

XVaNestedList :: *void;

XIMCallback :: struct {
    client_data: XPointer #align 8;
    callback:    XIMProc #align 8;
}

XICCallback :: struct {
    client_data: XPointer #align 8;
    callback:    XICProc #align 8;
}

XIMFeedback :: u64;

_XIMText :: struct {
    length:            u16 #align 2;
    feedback:          *XIMFeedback #align 8;
    encoding_is_wchar: s32 #align 4;
    _string:           union {
        multi_byte: *s8 #align 8;
        wide_char:  *s32 #align 8;
    };
}

XIMText :: _XIMText;

XIMPreeditState :: u64;

_XIMPreeditStateNotifyCallbackStruct :: struct {
    state: XIMPreeditState #align 8;
}

XIMPreeditStateNotifyCallbackStruct :: _XIMPreeditStateNotifyCallbackStruct;

XIMResetState :: u64;

XIMStringConversionFeedback :: u64;

_XIMStringConversionText :: struct {
    length:            u16 #align 2;
    feedback:          *XIMStringConversionFeedback #align 8;
    encoding_is_wchar: s32 #align 4;
    _string:           union {
        mbs: *s8 #align 8;
        wcs: *s32 #align 8;
    };
}

XIMStringConversionText :: _XIMStringConversionText;

XIMStringConversionPosition :: u16;

XIMStringConversionType :: u16;

XIMStringConversionOperation :: u16;

XIMCaretDirection :: enum u32 {
    XIMForwardChar      :: 0;
    XIMBackwardChar     :: 1;
    XIMForwardWord      :: 2;
    XIMBackwardWord     :: 3;
    XIMCaretUp          :: 4;
    XIMCaretDown        :: 5;
    XIMNextLine         :: 6;
    XIMPreviousLine     :: 7;
    XIMLineStart        :: 8;
    XIMLineEnd          :: 9;
    XIMAbsolutePosition :: 10;
    XIMDontChange       :: 11;
}

_XIMStringConversionCallbackStruct :: struct {
    position:  XIMStringConversionPosition #align 2;
    direction: XIMCaretDirection #align 4;
    operation: XIMStringConversionOperation #align 2;
    factor:    u16 #align 2;
    text:      *XIMStringConversionText #align 8;
}

XIMStringConversionCallbackStruct :: _XIMStringConversionCallbackStruct;

_XIMPreeditDrawCallbackStruct :: struct {
    caret:      s32 #align 4;
    chg_first:  s32 #align 4;
    chg_length: s32 #align 4;
    text:       *XIMText #align 8;
}

XIMPreeditDrawCallbackStruct :: _XIMPreeditDrawCallbackStruct;

XIMCaretStyle :: enum u32 {
    XIMIsInvisible :: 0;
    XIMIsPrimary   :: 1;
    XIMIsSecondary :: 2;
}

_XIMPreeditCaretCallbackStruct :: struct {
    position:  s32 #align 4;
    direction: XIMCaretDirection #align 4;
    style:     XIMCaretStyle #align 4;
}

XIMPreeditCaretCallbackStruct :: _XIMPreeditCaretCallbackStruct;

XIMStatusDataType :: enum u32 {
    XIMTextType   :: 0;
    XIMBitmapType :: 1;
}

_XIMStatusDrawCallbackStruct :: struct {
    type: XIMStatusDataType #align 4;
    data: union {
        text:   *XIMText #align 8;
        bitmap: Pixmap #align 8;
    };
}

XIMStatusDrawCallbackStruct :: _XIMStatusDrawCallbackStruct;

_XIMHotKeyTrigger :: struct {
    keysym:        KeySym #align 8;
    modifier:      s32 #align 4;
    modifier_mask: s32 #align 4;
}

XIMHotKeyTrigger :: _XIMHotKeyTrigger;

_XIMHotKeyTriggers :: struct {
    num_hot_key: s32 #align 4;
    key:         *XIMHotKeyTrigger #align 8;
}

XIMHotKeyTriggers :: _XIMHotKeyTriggers;

XIMHotKeyState :: u64;

XIMValuesList :: struct {
    count_values:     u16 #align 2;
    supported_values: **s8 #align 8;
}

XErrorHandler :: #type (unknown0: *Display, unknown1: *XErrorEvent) -> s32 #c_call;

XIOErrorHandler :: #type (unknown0: *Display) -> s32 #c_call;

XIOErrorExitHandler :: #type (unknown0: *Display, unknown1: *void) -> void #c_call;

XConnectionWatchProc :: #type (unknown0: *Display, unknown1: XPointer, unknown2: s32, unknown3: s32, unknown4: *XPointer) -> void #c_call;

gbm_device :: struct {}
}

SDL_SYSWM_TYPE :: enum u32 {
    UNKNOWN  :: 0;
    WINDOWS  :: 1;
    X11      :: 2;
    DIRECTFB :: 3;
    COCOA    :: 4;
    UIKIT    :: 5;
    WAYLAND  :: 6;
    MIR      :: 7;
    WINRT    :: 8;
    ANDROID  :: 9;
    VIVANTE  :: 10;
    OS2      :: 11;
    HAIKU    :: 12;
    KMSDRM   :: 13;
    RISCOS   :: 14;

    SDL_SYSWM_UNKNOWN  :: UNKNOWN;
    SDL_SYSWM_WINDOWS  :: WINDOWS;
    SDL_SYSWM_X11      :: X11;
    SDL_SYSWM_DIRECTFB :: DIRECTFB;
    SDL_SYSWM_COCOA    :: COCOA;
    SDL_SYSWM_UIKIT    :: UIKIT;
    SDL_SYSWM_WAYLAND  :: WAYLAND;
    SDL_SYSWM_MIR      :: MIR;
    SDL_SYSWM_WINRT    :: WINRT;
    SDL_SYSWM_ANDROID  :: ANDROID;
    SDL_SYSWM_VIVANTE  :: VIVANTE;
    SDL_SYSWM_OS2      :: OS2;
    SDL_SYSWM_HAIKU    :: HAIKU;
    SDL_SYSWM_KMSDRM   :: KMSDRM;
    SDL_SYSWM_RISCOS   :: RISCOS;
}

#if OS == .LINUX {
SDL_SysWMmsg :: struct {
    version:   SDL_version;
    subsystem: SDL_SYSWM_TYPE #align 4;
    msg:       union {
        x11:   struct {
            event: XEvent #align 8;
        };

        dummy: s32 #align 4;
    };
}

SDL_SysWMinfo :: struct {
    version:   SDL_version;
    subsystem: SDL_SYSWM_TYPE #align 4;
    info:      union {
        x11:    struct {
            display: *Display #align 8;
            window:  Window #align 8;
        };

        wl:     struct {
            display:        *wl_display #align 8;
            surface:        *wl_surface #align 8;
            shell_surface:  *void #align 8;
            egl_window:     *wl_egl_window #align 8;
            xdg_surface:    *xdg_surface #align 8;
            xdg_toplevel:   *xdg_toplevel #align 8;
            xdg_popup:      *xdg_popup #align 8;
            xdg_positioner: *xdg_positioner #align 8;
        };

        kmsdrm: struct {
            dev_index: s32 #align 4;
            drm_fd:    s32 #align 4;
            gbm_dev:   *gbm_device #align 8;
        };

        dummy:  [64] Uint8;
    };
}

SDL_GetWindowWMInfo :: (window: *SDL_Window, info: *SDL_SysWMinfo) -> SDL_bool #foreign libSDL2;
SDL_SysWMinfo_Enum :: union {
    x11:    struct {
        display: *Display #align 8;
        window:  Window #align 8;
    };

    wl:     struct {
        display:        *wl_display #align 8;
        surface:        *wl_surface #align 8;
        shell_surface:  *void #align 8;
        egl_window:     *wl_egl_window #align 8;
        xdg_surface:    *xdg_surface #align 8;
        xdg_toplevel:   *xdg_toplevel #align 8;
        xdg_popup:      *xdg_popup #align 8;
        xdg_positioner: *xdg_positioner #align 8;
    };

    kmsdrm: struct {
        dev_index: s32 #align 4;
        drm_fd:    s32 #align 4;
        gbm_dev:   *gbm_device #align 8;
    };

    dummy:  [64] Uint8;
}

SDL_SysWMinfo_Enum_1 :: struct {
    dev_index: s32 #align 4;
    drm_fd:    s32 #align 4;
    gbm_dev:   *gbm_device #align 8;
}

SDL_SysWMinfo_Enum_2 :: struct {
    display:        *wl_display #align 8;
    surface:        *wl_surface #align 8;
    shell_surface:  *void #align 8;
    egl_window:     *wl_egl_window #align 8;
    xdg_surface:    *xdg_surface #align 8;
    xdg_toplevel:   *xdg_toplevel #align 8;
    xdg_popup:      *xdg_popup #align 8;
    xdg_positioner: *xdg_positioner #align 8;
}

SDL_SysWMinfo_Enum_3 :: struct {
    display: *Display #align 8;
    window:  Window #align 8;
}

SDL_SysWMmsg_Enum :: union {
    x11:   struct {
        event: XEvent #align 8;
    };

    dummy: s32 #align 4;
}

SDL_SysWMmsg_Enum_4 :: struct {
    event: XEvent #align 8;
}

XClientMessageEvent_Enum :: union {
    b: [20] s8;
    s: [10] s16 #align 2;
    l: [5] s64 #align 8;
}

_XIMStatusDrawCallbackStruct_Enum :: union {
    text:   *XIMText #align 8;
    bitmap: Pixmap #align 8;
}

_XIMStringConversionText_Enum :: union {
    mbs: *s8 #align 8;
    wcs: *s32 #align 8;
}

_XIMText_Enum :: union {
    multi_byte: *s8 #align 8;
    wide_char:  *s32 #align 8;
}
} else {
#load "desktop_wm.jai";
}

SDL_GameControllerButtonBind_Enum :: union {
    button: s32 #align 4;
    axis:   s32 #align 4;
    hat:    struct {
        hat:      s32 #align 4;
        hat_mask: s32 #align 4;
    };
}

SDL_GameControllerButtonBind_Enum_5 :: struct {
    hat:      s32 #align 4;
    hat_mask: s32 #align 4;
}

SDL_RWops_Enum :: union {
    #if OS == .WINDOWS {
        windowsio: SDL_WindowsIO;
    }
    stdio:   struct {
        autoclose: SDL_bool #align 4;
        fp:        *void #align 8;
    };

    mem:     struct {
        base: *Uint8 #align 8;
        here: *Uint8 #align 8;
        stop: *Uint8 #align 8;
    };
    unknown: struct {
        data1: *void #align 8;
        data2: *void #align 8;
    };
}

SDL_RWops_Enum_6 :: struct {
    data1: *void #align 8;
    data2: *void #align 8;
}

SDL_RWops_Enum_7 :: struct {
    base: *Uint8 #align 8;
    here: *Uint8 #align 8;
    stop: *Uint8 #align 8;
}

SDL_RWops_Enum_8 :: struct {
    autoclose: SDL_bool #align 4;
    fp:        *void #align 8;
}

#scope_file


#scope_export
SDL_FALSE :: SDL_bool.SDL_FALSE;
SDL_TRUE :: SDL_bool.SDL_TRUE;
DUMMY_ENUM_VALUE :: SDL_DUMMY_ENUM.DUMMY_ENUM_VALUE;
SDL_ASSERTION_RETRY :: SDL_AssertState.SDL_ASSERTION_RETRY;
SDL_ASSERTION_BREAK :: SDL_AssertState.SDL_ASSERTION_BREAK;
SDL_ASSERTION_ABORT :: SDL_AssertState.SDL_ASSERTION_ABORT;
SDL_ASSERTION_IGNORE :: SDL_AssertState.SDL_ASSERTION_IGNORE;
SDL_ASSERTION_ALWAYS_IGNORE :: SDL_AssertState.SDL_ASSERTION_ALWAYS_IGNORE;
SDL_ENOMEM :: SDL_errorcode.SDL_ENOMEM;
SDL_EFREAD :: SDL_errorcode.SDL_EFREAD;
SDL_EFWRITE :: SDL_errorcode.SDL_EFWRITE;
SDL_EFSEEK :: SDL_errorcode.SDL_EFSEEK;
SDL_UNSUPPORTED :: SDL_errorcode.SDL_UNSUPPORTED;
SDL_LASTERROR :: SDL_errorcode.SDL_LASTERROR;
SDL_THREAD_PRIORITY_LOW :: SDL_ThreadPriority.SDL_THREAD_PRIORITY_LOW;
SDL_THREAD_PRIORITY_NORMAL :: SDL_ThreadPriority.SDL_THREAD_PRIORITY_NORMAL;
SDL_THREAD_PRIORITY_HIGH :: SDL_ThreadPriority.SDL_THREAD_PRIORITY_HIGH;
SDL_THREAD_PRIORITY_TIME_CRITICAL :: SDL_ThreadPriority.SDL_THREAD_PRIORITY_TIME_CRITICAL;
SDL_AUDIO_STOPPED :: SDL_AudioStatus.SDL_AUDIO_STOPPED;
SDL_AUDIO_PLAYING :: SDL_AudioStatus.SDL_AUDIO_PLAYING;
SDL_AUDIO_PAUSED :: SDL_AudioStatus.SDL_AUDIO_PAUSED;
SDL_PIXELTYPE_UNKNOWN :: SDL_PixelType.SDL_PIXELTYPE_UNKNOWN;
SDL_PIXELTYPE_INDEX1 :: SDL_PixelType.SDL_PIXELTYPE_INDEX1;
SDL_PIXELTYPE_INDEX4 :: SDL_PixelType.SDL_PIXELTYPE_INDEX4;
SDL_PIXELTYPE_INDEX8 :: SDL_PixelType.SDL_PIXELTYPE_INDEX8;
SDL_PIXELTYPE_PACKED8 :: SDL_PixelType.SDL_PIXELTYPE_PACKED8;
SDL_PIXELTYPE_PACKED16 :: SDL_PixelType.SDL_PIXELTYPE_PACKED16;
SDL_PIXELTYPE_PACKED32 :: SDL_PixelType.SDL_PIXELTYPE_PACKED32;
SDL_PIXELTYPE_ARRAYU8 :: SDL_PixelType.SDL_PIXELTYPE_ARRAYU8;
SDL_PIXELTYPE_ARRAYU16 :: SDL_PixelType.SDL_PIXELTYPE_ARRAYU16;
SDL_PIXELTYPE_ARRAYU32 :: SDL_PixelType.SDL_PIXELTYPE_ARRAYU32;
SDL_PIXELTYPE_ARRAYF16 :: SDL_PixelType.SDL_PIXELTYPE_ARRAYF16;
SDL_PIXELTYPE_ARRAYF32 :: SDL_PixelType.SDL_PIXELTYPE_ARRAYF32;
SDL_PIXELTYPE_INDEX2 :: SDL_PixelType.SDL_PIXELTYPE_INDEX2;
SDL_BITMAPORDER_NONE :: SDL_BitmapOrder.SDL_BITMAPORDER_NONE;
SDL_BITMAPORDER_4321 :: SDL_BitmapOrder.SDL_BITMAPORDER_4321;
SDL_BITMAPORDER_1234 :: SDL_BitmapOrder.SDL_BITMAPORDER_1234;
SDL_PACKEDORDER_NONE :: SDL_PackedOrder.SDL_PACKEDORDER_NONE;
SDL_PACKEDORDER_XRGB :: SDL_PackedOrder.SDL_PACKEDORDER_XRGB;
SDL_PACKEDORDER_RGBX :: SDL_PackedOrder.SDL_PACKEDORDER_RGBX;
SDL_PACKEDORDER_ARGB :: SDL_PackedOrder.SDL_PACKEDORDER_ARGB;
SDL_PACKEDORDER_RGBA :: SDL_PackedOrder.SDL_PACKEDORDER_RGBA;
SDL_PACKEDORDER_XBGR :: SDL_PackedOrder.SDL_PACKEDORDER_XBGR;
SDL_PACKEDORDER_BGRX :: SDL_PackedOrder.SDL_PACKEDORDER_BGRX;
SDL_PACKEDORDER_ABGR :: SDL_PackedOrder.SDL_PACKEDORDER_ABGR;
SDL_PACKEDORDER_BGRA :: SDL_PackedOrder.SDL_PACKEDORDER_BGRA;
SDL_ARRAYORDER_NONE :: SDL_ArrayOrder.SDL_ARRAYORDER_NONE;
SDL_ARRAYORDER_RGB :: SDL_ArrayOrder.SDL_ARRAYORDER_RGB;
SDL_ARRAYORDER_RGBA :: SDL_ArrayOrder.SDL_ARRAYORDER_RGBA;
SDL_ARRAYORDER_ARGB :: SDL_ArrayOrder.SDL_ARRAYORDER_ARGB;
SDL_ARRAYORDER_BGR :: SDL_ArrayOrder.SDL_ARRAYORDER_BGR;
SDL_ARRAYORDER_BGRA :: SDL_ArrayOrder.SDL_ARRAYORDER_BGRA;
SDL_ARRAYORDER_ABGR :: SDL_ArrayOrder.SDL_ARRAYORDER_ABGR;
SDL_PACKEDLAYOUT_NONE :: SDL_PackedLayout.SDL_PACKEDLAYOUT_NONE;
SDL_PACKEDLAYOUT_332 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_332;
SDL_PACKEDLAYOUT_4444 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_4444;
SDL_PACKEDLAYOUT_1555 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_1555;
SDL_PACKEDLAYOUT_5551 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_5551;
SDL_PACKEDLAYOUT_565 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_565;
SDL_PACKEDLAYOUT_8888 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_8888;
SDL_PACKEDLAYOUT_2101010 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_2101010;
SDL_PACKEDLAYOUT_1010102 :: SDL_PackedLayout.SDL_PACKEDLAYOUT_1010102;
SDL_PIXELFORMAT_UNKNOWN :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_UNKNOWN;
SDL_PIXELFORMAT_INDEX1LSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX1LSB;
SDL_PIXELFORMAT_INDEX1MSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX1MSB;
SDL_PIXELFORMAT_INDEX2LSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX2LSB;
SDL_PIXELFORMAT_INDEX2MSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX2MSB;
SDL_PIXELFORMAT_INDEX4LSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX4LSB;
SDL_PIXELFORMAT_INDEX4MSB :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX4MSB;
SDL_PIXELFORMAT_INDEX8 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_INDEX8;
SDL_PIXELFORMAT_RGB332 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB332;
SDL_PIXELFORMAT_XRGB4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XRGB4444;
SDL_PIXELFORMAT_RGB444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB444;
SDL_PIXELFORMAT_XBGR4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XBGR4444;
SDL_PIXELFORMAT_BGR444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGR444;
SDL_PIXELFORMAT_XRGB1555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XRGB1555;
SDL_PIXELFORMAT_RGB555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB555;
SDL_PIXELFORMAT_XBGR1555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XBGR1555;
SDL_PIXELFORMAT_BGR555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGR555;
SDL_PIXELFORMAT_ARGB4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ARGB4444;
SDL_PIXELFORMAT_RGBA4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBA4444;
SDL_PIXELFORMAT_ABGR4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ABGR4444;
SDL_PIXELFORMAT_BGRA4444 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRA4444;
SDL_PIXELFORMAT_ARGB1555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ARGB1555;
SDL_PIXELFORMAT_RGBA5551 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBA5551;
SDL_PIXELFORMAT_ABGR1555 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ABGR1555;
SDL_PIXELFORMAT_BGRA5551 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRA5551;
SDL_PIXELFORMAT_RGB565 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB565;
SDL_PIXELFORMAT_BGR565 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGR565;
SDL_PIXELFORMAT_RGB24 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB24;
SDL_PIXELFORMAT_BGR24 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGR24;
SDL_PIXELFORMAT_XRGB8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XRGB8888;
SDL_PIXELFORMAT_RGB888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGB888;
SDL_PIXELFORMAT_RGBX8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBX8888;
SDL_PIXELFORMAT_XBGR8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XBGR8888;
SDL_PIXELFORMAT_BGR888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGR888;
SDL_PIXELFORMAT_BGRX8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRX8888;
SDL_PIXELFORMAT_ARGB8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ARGB8888;
SDL_PIXELFORMAT_RGBA8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBA8888;
SDL_PIXELFORMAT_ABGR8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ABGR8888;
SDL_PIXELFORMAT_BGRA8888 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRA8888;
SDL_PIXELFORMAT_ARGB2101010 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ARGB2101010;
SDL_PIXELFORMAT_RGBA32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBA32;
SDL_PIXELFORMAT_ARGB32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ARGB32;
SDL_PIXELFORMAT_BGRA32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRA32;
SDL_PIXELFORMAT_ABGR32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_ABGR32;
SDL_PIXELFORMAT_RGBX32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_RGBX32;
SDL_PIXELFORMAT_XRGB32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XRGB32;
SDL_PIXELFORMAT_BGRX32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_BGRX32;
SDL_PIXELFORMAT_XBGR32 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_XBGR32;
SDL_PIXELFORMAT_YV12 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_YV12;
SDL_PIXELFORMAT_IYUV :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_IYUV;
SDL_PIXELFORMAT_YUY2 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_YUY2;
SDL_PIXELFORMAT_UYVY :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_UYVY;
SDL_PIXELFORMAT_YVYU :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_YVYU;
SDL_PIXELFORMAT_NV12 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_NV12;
SDL_PIXELFORMAT_NV21 :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_NV21;
SDL_PIXELFORMAT_EXTERNAL_OES :: SDL_PixelFormatEnum.SDL_PIXELFORMAT_EXTERNAL_OES;
SDL_BLENDMODE_NONE :: SDL_BlendMode.SDL_BLENDMODE_NONE;
SDL_BLENDMODE_BLEND :: SDL_BlendMode.SDL_BLENDMODE_BLEND;
SDL_BLENDMODE_ADD :: SDL_BlendMode.SDL_BLENDMODE_ADD;
SDL_BLENDMODE_MOD :: SDL_BlendMode.SDL_BLENDMODE_MOD;
SDL_BLENDMODE_MUL :: SDL_BlendMode.SDL_BLENDMODE_MUL;
SDL_BLENDMODE_INVALID :: SDL_BlendMode.SDL_BLENDMODE_INVALID;
SDL_BLENDOPERATION_ADD :: SDL_BlendOperation.SDL_BLENDOPERATION_ADD;
SDL_BLENDOPERATION_SUBTRACT :: SDL_BlendOperation.SDL_BLENDOPERATION_SUBTRACT;
SDL_BLENDOPERATION_REV_SUBTRACT :: SDL_BlendOperation.SDL_BLENDOPERATION_REV_SUBTRACT;
SDL_BLENDOPERATION_MINIMUM :: SDL_BlendOperation.SDL_BLENDOPERATION_MINIMUM;
SDL_BLENDOPERATION_MAXIMUM :: SDL_BlendOperation.SDL_BLENDOPERATION_MAXIMUM;
SDL_BLENDFACTOR_ZERO :: SDL_BlendFactor.SDL_BLENDFACTOR_ZERO;
SDL_BLENDFACTOR_ONE :: SDL_BlendFactor.SDL_BLENDFACTOR_ONE;
SDL_BLENDFACTOR_SRC_COLOR :: SDL_BlendFactor.SDL_BLENDFACTOR_SRC_COLOR;
SDL_BLENDFACTOR_ONE_MINUS_SRC_COLOR :: SDL_BlendFactor.SDL_BLENDFACTOR_ONE_MINUS_SRC_COLOR;
SDL_BLENDFACTOR_SRC_ALPHA :: SDL_BlendFactor.SDL_BLENDFACTOR_SRC_ALPHA;
SDL_BLENDFACTOR_ONE_MINUS_SRC_ALPHA :: SDL_BlendFactor.SDL_BLENDFACTOR_ONE_MINUS_SRC_ALPHA;
SDL_BLENDFACTOR_DST_COLOR :: SDL_BlendFactor.SDL_BLENDFACTOR_DST_COLOR;
SDL_BLENDFACTOR_ONE_MINUS_DST_COLOR :: SDL_BlendFactor.SDL_BLENDFACTOR_ONE_MINUS_DST_COLOR;
SDL_BLENDFACTOR_DST_ALPHA :: SDL_BlendFactor.SDL_BLENDFACTOR_DST_ALPHA;
SDL_BLENDFACTOR_ONE_MINUS_DST_ALPHA :: SDL_BlendFactor.SDL_BLENDFACTOR_ONE_MINUS_DST_ALPHA;
SDL_YUV_CONVERSION_JPEG :: SDL_YUV_CONVERSION_MODE.SDL_YUV_CONVERSION_JPEG;
SDL_YUV_CONVERSION_BT601 :: SDL_YUV_CONVERSION_MODE.SDL_YUV_CONVERSION_BT601;
SDL_YUV_CONVERSION_BT709 :: SDL_YUV_CONVERSION_MODE.SDL_YUV_CONVERSION_BT709;
SDL_YUV_CONVERSION_AUTOMATIC :: SDL_YUV_CONVERSION_MODE.SDL_YUV_CONVERSION_AUTOMATIC;
SDL_WINDOW_FULLSCREEN :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_FULLSCREEN;
SDL_WINDOW_OPENGL :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_OPENGL;
SDL_WINDOW_SHOWN :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_SHOWN;
SDL_WINDOW_HIDDEN :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_HIDDEN;
SDL_WINDOW_BORDERLESS :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_BORDERLESS;
SDL_WINDOW_RESIZABLE :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_RESIZABLE;
SDL_WINDOW_MINIMIZED :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_MINIMIZED;
SDL_WINDOW_MAXIMIZED :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_MAXIMIZED;
SDL_WINDOW_MOUSE_GRABBED :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_MOUSE_GRABBED;
SDL_WINDOW_INPUT_FOCUS :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_INPUT_FOCUS;
SDL_WINDOW_MOUSE_FOCUS :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_MOUSE_FOCUS;
SDL_WINDOW_FULLSCREEN_DESKTOP :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_FULLSCREEN_DESKTOP;
SDL_WINDOW_FOREIGN :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_FOREIGN;
SDL_WINDOW_ALLOW_HIGHDPI :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_ALLOW_HIGHDPI;
SDL_WINDOW_MOUSE_CAPTURE :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_MOUSE_CAPTURE;
SDL_WINDOW_ALWAYS_ON_TOP :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_ALWAYS_ON_TOP;
SDL_WINDOW_SKIP_TASKBAR :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_SKIP_TASKBAR;
SDL_WINDOW_UTILITY :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_UTILITY;
SDL_WINDOW_TOOLTIP :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_TOOLTIP;
SDL_WINDOW_POPUP_MENU :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_POPUP_MENU;
SDL_WINDOW_KEYBOARD_GRABBED :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_KEYBOARD_GRABBED;
SDL_WINDOW_VULKAN :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_VULKAN;
SDL_WINDOW_METAL :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_METAL;
SDL_WINDOW_INPUT_GRABBED :: cast(Uint32) SDL_WindowFlags.SDL_WINDOW_INPUT_GRABBED;
SDL_WINDOWEVENT_NONE :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_NONE;
SDL_WINDOWEVENT_SHOWN :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_SHOWN;
SDL_WINDOWEVENT_HIDDEN :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_HIDDEN;
SDL_WINDOWEVENT_EXPOSED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_EXPOSED;
SDL_WINDOWEVENT_MOVED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_MOVED;
SDL_WINDOWEVENT_RESIZED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_RESIZED;
SDL_WINDOWEVENT_SIZE_CHANGED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_SIZE_CHANGED;
SDL_WINDOWEVENT_MINIMIZED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_MINIMIZED;
SDL_WINDOWEVENT_MAXIMIZED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_MAXIMIZED;
SDL_WINDOWEVENT_RESTORED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_RESTORED;
SDL_WINDOWEVENT_ENTER :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_ENTER;
SDL_WINDOWEVENT_LEAVE :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_LEAVE;
SDL_WINDOWEVENT_FOCUS_GAINED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_FOCUS_GAINED;
SDL_WINDOWEVENT_FOCUS_LOST :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_FOCUS_LOST;
SDL_WINDOWEVENT_CLOSE :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_CLOSE;
SDL_WINDOWEVENT_TAKE_FOCUS :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_TAKE_FOCUS;
SDL_WINDOWEVENT_HIT_TEST :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_HIT_TEST;
SDL_WINDOWEVENT_ICCPROF_CHANGED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_ICCPROF_CHANGED;
SDL_WINDOWEVENT_DISPLAY_CHANGED :: cast(Uint8) SDL_WindowEventID.SDL_WINDOWEVENT_DISPLAY_CHANGED;
SDL_DISPLAYEVENT_NONE :: SDL_DisplayEventID.SDL_DISPLAYEVENT_NONE;
SDL_DISPLAYEVENT_ORIENTATION :: SDL_DisplayEventID.SDL_DISPLAYEVENT_ORIENTATION;
SDL_DISPLAYEVENT_CONNECTED :: SDL_DisplayEventID.SDL_DISPLAYEVENT_CONNECTED;
SDL_DISPLAYEVENT_DISCONNECTED :: SDL_DisplayEventID.SDL_DISPLAYEVENT_DISCONNECTED;
SDL_DISPLAYEVENT_MOVED :: SDL_DisplayEventID.SDL_DISPLAYEVENT_MOVED;
SDL_ORIENTATION_UNKNOWN :: SDL_DisplayOrientation.SDL_ORIENTATION_UNKNOWN;
SDL_ORIENTATION_LANDSCAPE :: SDL_DisplayOrientation.SDL_ORIENTATION_LANDSCAPE;
SDL_ORIENTATION_LANDSCAPE_FLIPPED :: SDL_DisplayOrientation.SDL_ORIENTATION_LANDSCAPE_FLIPPED;
SDL_ORIENTATION_PORTRAIT :: SDL_DisplayOrientation.SDL_ORIENTATION_PORTRAIT;
SDL_ORIENTATION_PORTRAIT_FLIPPED :: SDL_DisplayOrientation.SDL_ORIENTATION_PORTRAIT_FLIPPED;
SDL_FLASH_CANCEL :: SDL_FlashOperation.SDL_FLASH_CANCEL;
SDL_FLASH_BRIEFLY :: SDL_FlashOperation.SDL_FLASH_BRIEFLY;
SDL_FLASH_UNTIL_FOCUSED :: SDL_FlashOperation.SDL_FLASH_UNTIL_FOCUSED;
SDL_GL_RED_SIZE :: SDL_GLattr.SDL_GL_RED_SIZE;
SDL_GL_GREEN_SIZE :: SDL_GLattr.SDL_GL_GREEN_SIZE;
SDL_GL_BLUE_SIZE :: SDL_GLattr.SDL_GL_BLUE_SIZE;
SDL_GL_ALPHA_SIZE :: SDL_GLattr.SDL_GL_ALPHA_SIZE;
SDL_GL_BUFFER_SIZE :: SDL_GLattr.SDL_GL_BUFFER_SIZE;
SDL_GL_DOUBLEBUFFER :: SDL_GLattr.SDL_GL_DOUBLEBUFFER;
SDL_GL_DEPTH_SIZE :: SDL_GLattr.SDL_GL_DEPTH_SIZE;
SDL_GL_STENCIL_SIZE :: SDL_GLattr.SDL_GL_STENCIL_SIZE;
SDL_GL_ACCUM_RED_SIZE :: SDL_GLattr.SDL_GL_ACCUM_RED_SIZE;
SDL_GL_ACCUM_GREEN_SIZE :: SDL_GLattr.SDL_GL_ACCUM_GREEN_SIZE;
SDL_GL_ACCUM_BLUE_SIZE :: SDL_GLattr.SDL_GL_ACCUM_BLUE_SIZE;
SDL_GL_ACCUM_ALPHA_SIZE :: SDL_GLattr.SDL_GL_ACCUM_ALPHA_SIZE;
SDL_GL_STEREO :: SDL_GLattr.SDL_GL_STEREO;
SDL_GL_MULTISAMPLEBUFFERS :: SDL_GLattr.SDL_GL_MULTISAMPLEBUFFERS;
SDL_GL_MULTISAMPLESAMPLES :: SDL_GLattr.SDL_GL_MULTISAMPLESAMPLES;
SDL_GL_ACCELERATED_VISUAL :: SDL_GLattr.SDL_GL_ACCELERATED_VISUAL;
SDL_GL_RETAINED_BACKING :: SDL_GLattr.SDL_GL_RETAINED_BACKING;
SDL_GL_CONTEXT_MAJOR_VERSION :: SDL_GLattr.SDL_GL_CONTEXT_MAJOR_VERSION;
SDL_GL_CONTEXT_MINOR_VERSION :: SDL_GLattr.SDL_GL_CONTEXT_MINOR_VERSION;
SDL_GL_CONTEXT_EGL :: SDL_GLattr.SDL_GL_CONTEXT_EGL;
SDL_GL_CONTEXT_FLAGS :: SDL_GLattr.SDL_GL_CONTEXT_FLAGS;
SDL_GL_CONTEXT_PROFILE_MASK :: SDL_GLattr.SDL_GL_CONTEXT_PROFILE_MASK;
SDL_GL_SHARE_WITH_CURRENT_CONTEXT :: SDL_GLattr.SDL_GL_SHARE_WITH_CURRENT_CONTEXT;
SDL_GL_FRAMEBUFFER_SRGB_CAPABLE :: SDL_GLattr.SDL_GL_FRAMEBUFFER_SRGB_CAPABLE;
SDL_GL_CONTEXT_RELEASE_BEHAVIOR :: SDL_GLattr.SDL_GL_CONTEXT_RELEASE_BEHAVIOR;
SDL_GL_CONTEXT_RESET_NOTIFICATION :: SDL_GLattr.SDL_GL_CONTEXT_RESET_NOTIFICATION;
SDL_GL_CONTEXT_NO_ERROR :: SDL_GLattr.SDL_GL_CONTEXT_NO_ERROR;
SDL_GL_FLOATBUFFERS :: SDL_GLattr.SDL_GL_FLOATBUFFERS;
SDL_GL_CONTEXT_PROFILE_CORE :: SDL_GLprofile.SDL_GL_CONTEXT_PROFILE_CORE;
SDL_GL_CONTEXT_PROFILE_COMPATIBILITY :: SDL_GLprofile.SDL_GL_CONTEXT_PROFILE_COMPATIBILITY;
SDL_GL_CONTEXT_PROFILE_ES :: SDL_GLprofile.SDL_GL_CONTEXT_PROFILE_ES;
SDL_GL_CONTEXT_DEBUG_FLAG :: SDL_GLcontextFlag.SDL_GL_CONTEXT_DEBUG_FLAG;
SDL_GL_CONTEXT_FORWARD_COMPATIBLE_FLAG :: SDL_GLcontextFlag.SDL_GL_CONTEXT_FORWARD_COMPATIBLE_FLAG;
SDL_GL_CONTEXT_ROBUST_ACCESS_FLAG :: SDL_GLcontextFlag.SDL_GL_CONTEXT_ROBUST_ACCESS_FLAG;
SDL_GL_CONTEXT_RESET_ISOLATION_FLAG :: SDL_GLcontextFlag.SDL_GL_CONTEXT_RESET_ISOLATION_FLAG;
SDL_GL_CONTEXT_RELEASE_BEHAVIOR_NONE :: SDL_GLcontextReleaseFlag.SDL_GL_CONTEXT_RELEASE_BEHAVIOR_NONE;
SDL_GL_CONTEXT_RELEASE_BEHAVIOR_FLUSH :: SDL_GLcontextReleaseFlag.SDL_GL_CONTEXT_RELEASE_BEHAVIOR_FLUSH;
SDL_GL_CONTEXT_RESET_NO_NOTIFICATION :: SDL_GLContextResetNotification.SDL_GL_CONTEXT_RESET_NO_NOTIFICATION;
SDL_GL_CONTEXT_RESET_LOSE_CONTEXT :: SDL_GLContextResetNotification.SDL_GL_CONTEXT_RESET_LOSE_CONTEXT;
SDL_HITTEST_NORMAL :: SDL_HitTestResult.SDL_HITTEST_NORMAL;
SDL_HITTEST_DRAGGABLE :: SDL_HitTestResult.SDL_HITTEST_DRAGGABLE;
SDL_HITTEST_RESIZE_TOPLEFT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_TOPLEFT;
SDL_HITTEST_RESIZE_TOP :: SDL_HitTestResult.SDL_HITTEST_RESIZE_TOP;
SDL_HITTEST_RESIZE_TOPRIGHT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_TOPRIGHT;
SDL_HITTEST_RESIZE_RIGHT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_RIGHT;
SDL_HITTEST_RESIZE_BOTTOMRIGHT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_BOTTOMRIGHT;
SDL_HITTEST_RESIZE_BOTTOM :: SDL_HitTestResult.SDL_HITTEST_RESIZE_BOTTOM;
SDL_HITTEST_RESIZE_BOTTOMLEFT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_BOTTOMLEFT;
SDL_HITTEST_RESIZE_LEFT :: SDL_HitTestResult.SDL_HITTEST_RESIZE_LEFT;
SDL_SCANCODE_UNKNOWN :: SDL_Scancode.SDL_SCANCODE_UNKNOWN;
SDL_SCANCODE_A :: SDL_Scancode.SDL_SCANCODE_A;
SDL_SCANCODE_B :: SDL_Scancode.SDL_SCANCODE_B;
SDL_SCANCODE_C :: SDL_Scancode.SDL_SCANCODE_C;
SDL_SCANCODE_D :: SDL_Scancode.SDL_SCANCODE_D;
SDL_SCANCODE_E :: SDL_Scancode.SDL_SCANCODE_E;
SDL_SCANCODE_F :: SDL_Scancode.SDL_SCANCODE_F;
SDL_SCANCODE_G :: SDL_Scancode.SDL_SCANCODE_G;
SDL_SCANCODE_H :: SDL_Scancode.SDL_SCANCODE_H;
SDL_SCANCODE_I :: SDL_Scancode.SDL_SCANCODE_I;
SDL_SCANCODE_J :: SDL_Scancode.SDL_SCANCODE_J;
SDL_SCANCODE_K :: SDL_Scancode.SDL_SCANCODE_K;
SDL_SCANCODE_L :: SDL_Scancode.SDL_SCANCODE_L;
SDL_SCANCODE_M :: SDL_Scancode.SDL_SCANCODE_M;
SDL_SCANCODE_N :: SDL_Scancode.SDL_SCANCODE_N;
SDL_SCANCODE_O :: SDL_Scancode.SDL_SCANCODE_O;
SDL_SCANCODE_P :: SDL_Scancode.SDL_SCANCODE_P;
SDL_SCANCODE_Q :: SDL_Scancode.SDL_SCANCODE_Q;
SDL_SCANCODE_R :: SDL_Scancode.SDL_SCANCODE_R;
SDL_SCANCODE_S :: SDL_Scancode.SDL_SCANCODE_S;
SDL_SCANCODE_T :: SDL_Scancode.SDL_SCANCODE_T;
SDL_SCANCODE_U :: SDL_Scancode.SDL_SCANCODE_U;
SDL_SCANCODE_V :: SDL_Scancode.SDL_SCANCODE_V;
SDL_SCANCODE_W :: SDL_Scancode.SDL_SCANCODE_W;
SDL_SCANCODE_X :: SDL_Scancode.SDL_SCANCODE_X;
SDL_SCANCODE_Y :: SDL_Scancode.SDL_SCANCODE_Y;
SDL_SCANCODE_Z :: SDL_Scancode.SDL_SCANCODE_Z;
SDL_SCANCODE_1 :: SDL_Scancode.SDL_SCANCODE_1;
SDL_SCANCODE_2 :: SDL_Scancode.SDL_SCANCODE_2;
SDL_SCANCODE_3 :: SDL_Scancode.SDL_SCANCODE_3;
SDL_SCANCODE_4 :: SDL_Scancode.SDL_SCANCODE_4;
SDL_SCANCODE_5 :: SDL_Scancode.SDL_SCANCODE_5;
SDL_SCANCODE_6 :: SDL_Scancode.SDL_SCANCODE_6;
SDL_SCANCODE_7 :: SDL_Scancode.SDL_SCANCODE_7;
SDL_SCANCODE_8 :: SDL_Scancode.SDL_SCANCODE_8;
SDL_SCANCODE_9 :: SDL_Scancode.SDL_SCANCODE_9;
SDL_SCANCODE_0 :: SDL_Scancode.SDL_SCANCODE_0;
SDL_SCANCODE_RETURN :: SDL_Scancode.SDL_SCANCODE_RETURN;
SDL_SCANCODE_ESCAPE :: SDL_Scancode.SDL_SCANCODE_ESCAPE;
SDL_SCANCODE_BACKSPACE :: SDL_Scancode.SDL_SCANCODE_BACKSPACE;
SDL_SCANCODE_TAB :: SDL_Scancode.SDL_SCANCODE_TAB;
SDL_SCANCODE_SPACE :: SDL_Scancode.SDL_SCANCODE_SPACE;
SDL_SCANCODE_MINUS :: SDL_Scancode.SDL_SCANCODE_MINUS;
SDL_SCANCODE_EQUALS :: SDL_Scancode.SDL_SCANCODE_EQUALS;
SDL_SCANCODE_LEFTBRACKET :: SDL_Scancode.SDL_SCANCODE_LEFTBRACKET;
SDL_SCANCODE_RIGHTBRACKET :: SDL_Scancode.SDL_SCANCODE_RIGHTBRACKET;
SDL_SCANCODE_BACKSLASH :: SDL_Scancode.SDL_SCANCODE_BACKSLASH;
SDL_SCANCODE_NONUSHASH :: SDL_Scancode.SDL_SCANCODE_NONUSHASH;
SDL_SCANCODE_SEMICOLON :: SDL_Scancode.SDL_SCANCODE_SEMICOLON;
SDL_SCANCODE_APOSTROPHE :: SDL_Scancode.SDL_SCANCODE_APOSTROPHE;
SDL_SCANCODE_GRAVE :: SDL_Scancode.SDL_SCANCODE_GRAVE;
SDL_SCANCODE_COMMA :: SDL_Scancode.SDL_SCANCODE_COMMA;
SDL_SCANCODE_PERIOD :: SDL_Scancode.SDL_SCANCODE_PERIOD;
SDL_SCANCODE_SLASH :: SDL_Scancode.SDL_SCANCODE_SLASH;
SDL_SCANCODE_CAPSLOCK :: SDL_Scancode.SDL_SCANCODE_CAPSLOCK;
SDL_SCANCODE_F1 :: SDL_Scancode.SDL_SCANCODE_F1;
SDL_SCANCODE_F2 :: SDL_Scancode.SDL_SCANCODE_F2;
SDL_SCANCODE_F3 :: SDL_Scancode.SDL_SCANCODE_F3;
SDL_SCANCODE_F4 :: SDL_Scancode.SDL_SCANCODE_F4;
SDL_SCANCODE_F5 :: SDL_Scancode.SDL_SCANCODE_F5;
SDL_SCANCODE_F6 :: SDL_Scancode.SDL_SCANCODE_F6;
SDL_SCANCODE_F7 :: SDL_Scancode.SDL_SCANCODE_F7;
SDL_SCANCODE_F8 :: SDL_Scancode.SDL_SCANCODE_F8;
SDL_SCANCODE_F9 :: SDL_Scancode.SDL_SCANCODE_F9;
SDL_SCANCODE_F10 :: SDL_Scancode.SDL_SCANCODE_F10;
SDL_SCANCODE_F11 :: SDL_Scancode.SDL_SCANCODE_F11;
SDL_SCANCODE_F12 :: SDL_Scancode.SDL_SCANCODE_F12;
SDL_SCANCODE_PRINTSCREEN :: SDL_Scancode.SDL_SCANCODE_PRINTSCREEN;
SDL_SCANCODE_SCROLLLOCK :: SDL_Scancode.SDL_SCANCODE_SCROLLLOCK;
SDL_SCANCODE_PAUSE :: SDL_Scancode.SDL_SCANCODE_PAUSE;
SDL_SCANCODE_INSERT :: SDL_Scancode.SDL_SCANCODE_INSERT;
SDL_SCANCODE_HOME :: SDL_Scancode.SDL_SCANCODE_HOME;
SDL_SCANCODE_PAGEUP :: SDL_Scancode.SDL_SCANCODE_PAGEUP;
SDL_SCANCODE_DELETE :: SDL_Scancode.SDL_SCANCODE_DELETE;
SDL_SCANCODE_END :: SDL_Scancode.SDL_SCANCODE_END;
SDL_SCANCODE_PAGEDOWN :: SDL_Scancode.SDL_SCANCODE_PAGEDOWN;
SDL_SCANCODE_RIGHT :: SDL_Scancode.SDL_SCANCODE_RIGHT;
SDL_SCANCODE_LEFT :: SDL_Scancode.SDL_SCANCODE_LEFT;
SDL_SCANCODE_DOWN :: SDL_Scancode.SDL_SCANCODE_DOWN;
SDL_SCANCODE_UP :: SDL_Scancode.SDL_SCANCODE_UP;
SDL_SCANCODE_NUMLOCKCLEAR :: SDL_Scancode.SDL_SCANCODE_NUMLOCKCLEAR;
SDL_SCANCODE_KP_DIVIDE :: SDL_Scancode.SDL_SCANCODE_KP_DIVIDE;
SDL_SCANCODE_KP_MULTIPLY :: SDL_Scancode.SDL_SCANCODE_KP_MULTIPLY;
SDL_SCANCODE_KP_MINUS :: SDL_Scancode.SDL_SCANCODE_KP_MINUS;
SDL_SCANCODE_KP_PLUS :: SDL_Scancode.SDL_SCANCODE_KP_PLUS;
SDL_SCANCODE_KP_ENTER :: SDL_Scancode.SDL_SCANCODE_KP_ENTER;
SDL_SCANCODE_KP_1 :: SDL_Scancode.SDL_SCANCODE_KP_1;
SDL_SCANCODE_KP_2 :: SDL_Scancode.SDL_SCANCODE_KP_2;
SDL_SCANCODE_KP_3 :: SDL_Scancode.SDL_SCANCODE_KP_3;
SDL_SCANCODE_KP_4 :: SDL_Scancode.SDL_SCANCODE_KP_4;
SDL_SCANCODE_KP_5 :: SDL_Scancode.SDL_SCANCODE_KP_5;
SDL_SCANCODE_KP_6 :: SDL_Scancode.SDL_SCANCODE_KP_6;
SDL_SCANCODE_KP_7 :: SDL_Scancode.SDL_SCANCODE_KP_7;
SDL_SCANCODE_KP_8 :: SDL_Scancode.SDL_SCANCODE_KP_8;
SDL_SCANCODE_KP_9 :: SDL_Scancode.SDL_SCANCODE_KP_9;
SDL_SCANCODE_KP_0 :: SDL_Scancode.SDL_SCANCODE_KP_0;
SDL_SCANCODE_KP_PERIOD :: SDL_Scancode.SDL_SCANCODE_KP_PERIOD;
SDL_SCANCODE_NONUSBACKSLASH :: SDL_Scancode.SDL_SCANCODE_NONUSBACKSLASH;
SDL_SCANCODE_APPLICATION :: SDL_Scancode.SDL_SCANCODE_APPLICATION;
SDL_SCANCODE_POWER :: SDL_Scancode.SDL_SCANCODE_POWER;
SDL_SCANCODE_KP_EQUALS :: SDL_Scancode.SDL_SCANCODE_KP_EQUALS;
SDL_SCANCODE_F13 :: SDL_Scancode.SDL_SCANCODE_F13;
SDL_SCANCODE_F14 :: SDL_Scancode.SDL_SCANCODE_F14;
SDL_SCANCODE_F15 :: SDL_Scancode.SDL_SCANCODE_F15;
SDL_SCANCODE_F16 :: SDL_Scancode.SDL_SCANCODE_F16;
SDL_SCANCODE_F17 :: SDL_Scancode.SDL_SCANCODE_F17;
SDL_SCANCODE_F18 :: SDL_Scancode.SDL_SCANCODE_F18;
SDL_SCANCODE_F19 :: SDL_Scancode.SDL_SCANCODE_F19;
SDL_SCANCODE_F20 :: SDL_Scancode.SDL_SCANCODE_F20;
SDL_SCANCODE_F21 :: SDL_Scancode.SDL_SCANCODE_F21;
SDL_SCANCODE_F22 :: SDL_Scancode.SDL_SCANCODE_F22;
SDL_SCANCODE_F23 :: SDL_Scancode.SDL_SCANCODE_F23;
SDL_SCANCODE_F24 :: SDL_Scancode.SDL_SCANCODE_F24;
SDL_SCANCODE_EXECUTE :: SDL_Scancode.SDL_SCANCODE_EXECUTE;
SDL_SCANCODE_HELP :: SDL_Scancode.SDL_SCANCODE_HELP;
SDL_SCANCODE_MENU :: SDL_Scancode.SDL_SCANCODE_MENU;
SDL_SCANCODE_SELECT :: SDL_Scancode.SDL_SCANCODE_SELECT;
SDL_SCANCODE_STOP :: SDL_Scancode.SDL_SCANCODE_STOP;
SDL_SCANCODE_AGAIN :: SDL_Scancode.SDL_SCANCODE_AGAIN;
SDL_SCANCODE_UNDO :: SDL_Scancode.SDL_SCANCODE_UNDO;
SDL_SCANCODE_CUT :: SDL_Scancode.SDL_SCANCODE_CUT;
SDL_SCANCODE_COPY :: SDL_Scancode.SDL_SCANCODE_COPY;
SDL_SCANCODE_PASTE :: SDL_Scancode.SDL_SCANCODE_PASTE;
SDL_SCANCODE_FIND :: SDL_Scancode.SDL_SCANCODE_FIND;
SDL_SCANCODE_MUTE :: SDL_Scancode.SDL_SCANCODE_MUTE;
SDL_SCANCODE_VOLUMEUP :: SDL_Scancode.SDL_SCANCODE_VOLUMEUP;
SDL_SCANCODE_VOLUMEDOWN :: SDL_Scancode.SDL_SCANCODE_VOLUMEDOWN;
SDL_SCANCODE_KP_COMMA :: SDL_Scancode.SDL_SCANCODE_KP_COMMA;
SDL_SCANCODE_KP_EQUALSAS400 :: SDL_Scancode.SDL_SCANCODE_KP_EQUALSAS400;
SDL_SCANCODE_INTERNATIONAL1 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL1;
SDL_SCANCODE_INTERNATIONAL2 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL2;
SDL_SCANCODE_INTERNATIONAL3 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL3;
SDL_SCANCODE_INTERNATIONAL4 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL4;
SDL_SCANCODE_INTERNATIONAL5 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL5;
SDL_SCANCODE_INTERNATIONAL6 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL6;
SDL_SCANCODE_INTERNATIONAL7 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL7;
SDL_SCANCODE_INTERNATIONAL8 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL8;
SDL_SCANCODE_INTERNATIONAL9 :: SDL_Scancode.SDL_SCANCODE_INTERNATIONAL9;
SDL_SCANCODE_LANG1 :: SDL_Scancode.SDL_SCANCODE_LANG1;
SDL_SCANCODE_LANG2 :: SDL_Scancode.SDL_SCANCODE_LANG2;
SDL_SCANCODE_LANG3 :: SDL_Scancode.SDL_SCANCODE_LANG3;
SDL_SCANCODE_LANG4 :: SDL_Scancode.SDL_SCANCODE_LANG4;
SDL_SCANCODE_LANG5 :: SDL_Scancode.SDL_SCANCODE_LANG5;
SDL_SCANCODE_LANG6 :: SDL_Scancode.SDL_SCANCODE_LANG6;
SDL_SCANCODE_LANG7 :: SDL_Scancode.SDL_SCANCODE_LANG7;
SDL_SCANCODE_LANG8 :: SDL_Scancode.SDL_SCANCODE_LANG8;
SDL_SCANCODE_LANG9 :: SDL_Scancode.SDL_SCANCODE_LANG9;
SDL_SCANCODE_ALTERASE :: SDL_Scancode.SDL_SCANCODE_ALTERASE;
SDL_SCANCODE_SYSREQ :: SDL_Scancode.SDL_SCANCODE_SYSREQ;
SDL_SCANCODE_CANCEL :: SDL_Scancode.SDL_SCANCODE_CANCEL;
SDL_SCANCODE_CLEAR :: SDL_Scancode.SDL_SCANCODE_CLEAR;
SDL_SCANCODE_PRIOR :: SDL_Scancode.SDL_SCANCODE_PRIOR;
SDL_SCANCODE_RETURN2 :: SDL_Scancode.SDL_SCANCODE_RETURN2;
SDL_SCANCODE_SEPARATOR :: SDL_Scancode.SDL_SCANCODE_SEPARATOR;
SDL_SCANCODE_OUT :: SDL_Scancode.SDL_SCANCODE_OUT;
SDL_SCANCODE_OPER :: SDL_Scancode.SDL_SCANCODE_OPER;
SDL_SCANCODE_CLEARAGAIN :: SDL_Scancode.SDL_SCANCODE_CLEARAGAIN;
SDL_SCANCODE_CRSEL :: SDL_Scancode.SDL_SCANCODE_CRSEL;
SDL_SCANCODE_EXSEL :: SDL_Scancode.SDL_SCANCODE_EXSEL;
SDL_SCANCODE_KP_00 :: SDL_Scancode.SDL_SCANCODE_KP_00;
SDL_SCANCODE_KP_000 :: SDL_Scancode.SDL_SCANCODE_KP_000;
SDL_SCANCODE_THOUSANDSSEPARATOR :: SDL_Scancode.SDL_SCANCODE_THOUSANDSSEPARATOR;
SDL_SCANCODE_DECIMALSEPARATOR :: SDL_Scancode.SDL_SCANCODE_DECIMALSEPARATOR;
SDL_SCANCODE_CURRENCYUNIT :: SDL_Scancode.SDL_SCANCODE_CURRENCYUNIT;
SDL_SCANCODE_CURRENCYSUBUNIT :: SDL_Scancode.SDL_SCANCODE_CURRENCYSUBUNIT;
SDL_SCANCODE_KP_LEFTPAREN :: SDL_Scancode.SDL_SCANCODE_KP_LEFTPAREN;
SDL_SCANCODE_KP_RIGHTPAREN :: SDL_Scancode.SDL_SCANCODE_KP_RIGHTPAREN;
SDL_SCANCODE_KP_LEFTBRACE :: SDL_Scancode.SDL_SCANCODE_KP_LEFTBRACE;
SDL_SCANCODE_KP_RIGHTBRACE :: SDL_Scancode.SDL_SCANCODE_KP_RIGHTBRACE;
SDL_SCANCODE_KP_TAB :: SDL_Scancode.SDL_SCANCODE_KP_TAB;
SDL_SCANCODE_KP_BACKSPACE :: SDL_Scancode.SDL_SCANCODE_KP_BACKSPACE;
SDL_SCANCODE_KP_A :: SDL_Scancode.SDL_SCANCODE_KP_A;
SDL_SCANCODE_KP_B :: SDL_Scancode.SDL_SCANCODE_KP_B;
SDL_SCANCODE_KP_C :: SDL_Scancode.SDL_SCANCODE_KP_C;
SDL_SCANCODE_KP_D :: SDL_Scancode.SDL_SCANCODE_KP_D;
SDL_SCANCODE_KP_E :: SDL_Scancode.SDL_SCANCODE_KP_E;
SDL_SCANCODE_KP_F :: SDL_Scancode.SDL_SCANCODE_KP_F;
SDL_SCANCODE_KP_XOR :: SDL_Scancode.SDL_SCANCODE_KP_XOR;
SDL_SCANCODE_KP_POWER :: SDL_Scancode.SDL_SCANCODE_KP_POWER;
SDL_SCANCODE_KP_PERCENT :: SDL_Scancode.SDL_SCANCODE_KP_PERCENT;
SDL_SCANCODE_KP_LESS :: SDL_Scancode.SDL_SCANCODE_KP_LESS;
SDL_SCANCODE_KP_GREATER :: SDL_Scancode.SDL_SCANCODE_KP_GREATER;
SDL_SCANCODE_KP_AMPERSAND :: SDL_Scancode.SDL_SCANCODE_KP_AMPERSAND;
SDL_SCANCODE_KP_DBLAMPERSAND :: SDL_Scancode.SDL_SCANCODE_KP_DBLAMPERSAND;
SDL_SCANCODE_KP_VERTICALBAR :: SDL_Scancode.SDL_SCANCODE_KP_VERTICALBAR;
SDL_SCANCODE_KP_DBLVERTICALBAR :: SDL_Scancode.SDL_SCANCODE_KP_DBLVERTICALBAR;
SDL_SCANCODE_KP_COLON :: SDL_Scancode.SDL_SCANCODE_KP_COLON;
SDL_SCANCODE_KP_HASH :: SDL_Scancode.SDL_SCANCODE_KP_HASH;
SDL_SCANCODE_KP_SPACE :: SDL_Scancode.SDL_SCANCODE_KP_SPACE;
SDL_SCANCODE_KP_AT :: SDL_Scancode.SDL_SCANCODE_KP_AT;
SDL_SCANCODE_KP_EXCLAM :: SDL_Scancode.SDL_SCANCODE_KP_EXCLAM;
SDL_SCANCODE_KP_MEMSTORE :: SDL_Scancode.SDL_SCANCODE_KP_MEMSTORE;
SDL_SCANCODE_KP_MEMRECALL :: SDL_Scancode.SDL_SCANCODE_KP_MEMRECALL;
SDL_SCANCODE_KP_MEMCLEAR :: SDL_Scancode.SDL_SCANCODE_KP_MEMCLEAR;
SDL_SCANCODE_KP_MEMADD :: SDL_Scancode.SDL_SCANCODE_KP_MEMADD;
SDL_SCANCODE_KP_MEMSUBTRACT :: SDL_Scancode.SDL_SCANCODE_KP_MEMSUBTRACT;
SDL_SCANCODE_KP_MEMMULTIPLY :: SDL_Scancode.SDL_SCANCODE_KP_MEMMULTIPLY;
SDL_SCANCODE_KP_MEMDIVIDE :: SDL_Scancode.SDL_SCANCODE_KP_MEMDIVIDE;
SDL_SCANCODE_KP_PLUSMINUS :: SDL_Scancode.SDL_SCANCODE_KP_PLUSMINUS;
SDL_SCANCODE_KP_CLEAR :: SDL_Scancode.SDL_SCANCODE_KP_CLEAR;
SDL_SCANCODE_KP_CLEARENTRY :: SDL_Scancode.SDL_SCANCODE_KP_CLEARENTRY;
SDL_SCANCODE_KP_BINARY :: SDL_Scancode.SDL_SCANCODE_KP_BINARY;
SDL_SCANCODE_KP_OCTAL :: SDL_Scancode.SDL_SCANCODE_KP_OCTAL;
SDL_SCANCODE_KP_DECIMAL :: SDL_Scancode.SDL_SCANCODE_KP_DECIMAL;
SDL_SCANCODE_KP_HEXADECIMAL :: SDL_Scancode.SDL_SCANCODE_KP_HEXADECIMAL;
SDL_SCANCODE_LCTRL :: SDL_Scancode.SDL_SCANCODE_LCTRL;
SDL_SCANCODE_LSHIFT :: SDL_Scancode.SDL_SCANCODE_LSHIFT;
SDL_SCANCODE_LALT :: SDL_Scancode.SDL_SCANCODE_LALT;
SDL_SCANCODE_LGUI :: SDL_Scancode.SDL_SCANCODE_LGUI;
SDL_SCANCODE_RCTRL :: SDL_Scancode.SDL_SCANCODE_RCTRL;
SDL_SCANCODE_RSHIFT :: SDL_Scancode.SDL_SCANCODE_RSHIFT;
SDL_SCANCODE_RALT :: SDL_Scancode.SDL_SCANCODE_RALT;
SDL_SCANCODE_RGUI :: SDL_Scancode.SDL_SCANCODE_RGUI;
SDL_SCANCODE_MODE :: SDL_Scancode.SDL_SCANCODE_MODE;
SDL_SCANCODE_AUDIONEXT :: SDL_Scancode.SDL_SCANCODE_AUDIONEXT;
SDL_SCANCODE_AUDIOPREV :: SDL_Scancode.SDL_SCANCODE_AUDIOPREV;
SDL_SCANCODE_AUDIOSTOP :: SDL_Scancode.SDL_SCANCODE_AUDIOSTOP;
SDL_SCANCODE_AUDIOPLAY :: SDL_Scancode.SDL_SCANCODE_AUDIOPLAY;
SDL_SCANCODE_AUDIOMUTE :: SDL_Scancode.SDL_SCANCODE_AUDIOMUTE;
SDL_SCANCODE_MEDIASELECT :: SDL_Scancode.SDL_SCANCODE_MEDIASELECT;
SDL_SCANCODE_WWW :: SDL_Scancode.SDL_SCANCODE_WWW;
SDL_SCANCODE_MAIL :: SDL_Scancode.SDL_SCANCODE_MAIL;
SDL_SCANCODE_CALCULATOR :: SDL_Scancode.SDL_SCANCODE_CALCULATOR;
SDL_SCANCODE_COMPUTER :: SDL_Scancode.SDL_SCANCODE_COMPUTER;
SDL_SCANCODE_AC_SEARCH :: SDL_Scancode.SDL_SCANCODE_AC_SEARCH;
SDL_SCANCODE_AC_HOME :: SDL_Scancode.SDL_SCANCODE_AC_HOME;
SDL_SCANCODE_AC_BACK :: SDL_Scancode.SDL_SCANCODE_AC_BACK;
SDL_SCANCODE_AC_FORWARD :: SDL_Scancode.SDL_SCANCODE_AC_FORWARD;
SDL_SCANCODE_AC_STOP :: SDL_Scancode.SDL_SCANCODE_AC_STOP;
SDL_SCANCODE_AC_REFRESH :: SDL_Scancode.SDL_SCANCODE_AC_REFRESH;
SDL_SCANCODE_AC_BOOKMARKS :: SDL_Scancode.SDL_SCANCODE_AC_BOOKMARKS;
SDL_SCANCODE_BRIGHTNESSDOWN :: SDL_Scancode.SDL_SCANCODE_BRIGHTNESSDOWN;
SDL_SCANCODE_BRIGHTNESSUP :: SDL_Scancode.SDL_SCANCODE_BRIGHTNESSUP;
SDL_SCANCODE_DISPLAYSWITCH :: SDL_Scancode.SDL_SCANCODE_DISPLAYSWITCH;
SDL_SCANCODE_KBDILLUMTOGGLE :: SDL_Scancode.SDL_SCANCODE_KBDILLUMTOGGLE;
SDL_SCANCODE_KBDILLUMDOWN :: SDL_Scancode.SDL_SCANCODE_KBDILLUMDOWN;
SDL_SCANCODE_KBDILLUMUP :: SDL_Scancode.SDL_SCANCODE_KBDILLUMUP;
SDL_SCANCODE_EJECT :: SDL_Scancode.SDL_SCANCODE_EJECT;
SDL_SCANCODE_SLEEP :: SDL_Scancode.SDL_SCANCODE_SLEEP;
SDL_SCANCODE_APP1 :: SDL_Scancode.SDL_SCANCODE_APP1;
SDL_SCANCODE_APP2 :: SDL_Scancode.SDL_SCANCODE_APP2;
SDL_SCANCODE_AUDIOREWIND :: SDL_Scancode.SDL_SCANCODE_AUDIOREWIND;
SDL_SCANCODE_AUDIOFASTFORWARD :: SDL_Scancode.SDL_SCANCODE_AUDIOFASTFORWARD;
SDL_SCANCODE_SOFTLEFT :: SDL_Scancode.SDL_SCANCODE_SOFTLEFT;
SDL_SCANCODE_SOFTRIGHT :: SDL_Scancode.SDL_SCANCODE_SOFTRIGHT;
SDL_SCANCODE_CALL :: SDL_Scancode.SDL_SCANCODE_CALL;
SDL_SCANCODE_ENDCALL :: SDL_Scancode.SDL_SCANCODE_ENDCALL;
SDL_NUM_SCANCODES :: SDL_Scancode.SDL_NUM_SCANCODES;
SDLK_UNKNOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_UNKNOWN;
SDLK_RETURN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RETURN;
SDLK_ESCAPE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_ESCAPE;
SDLK_BACKSPACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_BACKSPACE;
SDLK_TAB :: cast(SDL_Keycode) SDL_KeyCode.SDLK_TAB;
SDLK_SPACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SPACE;
SDLK_EXCLAIM :: cast(SDL_Keycode) SDL_KeyCode.SDLK_EXCLAIM;
SDLK_QUOTEDBL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_QUOTEDBL;
SDLK_HASH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_HASH;
SDLK_PERCENT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PERCENT;
SDLK_DOLLAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_DOLLAR;
SDLK_AMPERSAND :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AMPERSAND;
SDLK_QUOTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_QUOTE;
SDLK_LEFTPAREN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LEFTPAREN;
SDLK_RIGHTPAREN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RIGHTPAREN;
SDLK_ASTERISK :: cast(SDL_Keycode) SDL_KeyCode.SDLK_ASTERISK;
SDLK_PLUS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PLUS;
SDLK_COMMA :: cast(SDL_Keycode) SDL_KeyCode.SDLK_COMMA;
SDLK_MINUS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MINUS;
SDLK_PERIOD :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PERIOD;
SDLK_SLASH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SLASH;
SDLK_0 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_0;
SDLK_1 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_1;
SDLK_2 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_2;
SDLK_3 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_3;
SDLK_4 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_4;
SDLK_5 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_5;
SDLK_6 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_6;
SDLK_7 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_7;
SDLK_8 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_8;
SDLK_9 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_9;
SDLK_COLON :: cast(SDL_Keycode) SDL_KeyCode.SDLK_COLON;
SDLK_SEMICOLON :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SEMICOLON;
SDLK_LESS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LESS;
SDLK_EQUALS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_EQUALS;
SDLK_GREATER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_GREATER;
SDLK_QUESTION :: cast(SDL_Keycode) SDL_KeyCode.SDLK_QUESTION;
SDLK_AT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AT;
SDLK_LEFTBRACKET :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LEFTBRACKET;
SDLK_BACKSLASH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_BACKSLASH;
SDLK_RIGHTBRACKET :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RIGHTBRACKET;
SDLK_CARET :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CARET;
SDLK_UNDERSCORE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_UNDERSCORE;
SDLK_BACKQUOTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_BACKQUOTE;
SDLK_a :: cast(SDL_Keycode) SDL_KeyCode.SDLK_a;
SDLK_b :: cast(SDL_Keycode) SDL_KeyCode.SDLK_b;
SDLK_c :: cast(SDL_Keycode) SDL_KeyCode.SDLK_c;
SDLK_d :: cast(SDL_Keycode) SDL_KeyCode.SDLK_d;
SDLK_e :: cast(SDL_Keycode) SDL_KeyCode.SDLK_e;
SDLK_f :: cast(SDL_Keycode) SDL_KeyCode.SDLK_f;
SDLK_g :: cast(SDL_Keycode) SDL_KeyCode.SDLK_g;
SDLK_h :: cast(SDL_Keycode) SDL_KeyCode.SDLK_h;
SDLK_i :: cast(SDL_Keycode) SDL_KeyCode.SDLK_i;
SDLK_j :: cast(SDL_Keycode) SDL_KeyCode.SDLK_j;
SDLK_k :: cast(SDL_Keycode) SDL_KeyCode.SDLK_k;
SDLK_l :: cast(SDL_Keycode) SDL_KeyCode.SDLK_l;
SDLK_m :: cast(SDL_Keycode) SDL_KeyCode.SDLK_m;
SDLK_n :: cast(SDL_Keycode) SDL_KeyCode.SDLK_n;
SDLK_o :: cast(SDL_Keycode) SDL_KeyCode.SDLK_o;
SDLK_p :: cast(SDL_Keycode) SDL_KeyCode.SDLK_p;
SDLK_q :: cast(SDL_Keycode) SDL_KeyCode.SDLK_q;
SDLK_r :: cast(SDL_Keycode) SDL_KeyCode.SDLK_r;
SDLK_s :: cast(SDL_Keycode) SDL_KeyCode.SDLK_s;
SDLK_t :: cast(SDL_Keycode) SDL_KeyCode.SDLK_t;
SDLK_u :: cast(SDL_Keycode) SDL_KeyCode.SDLK_u;
SDLK_v :: cast(SDL_Keycode) SDL_KeyCode.SDLK_v;
SDLK_w :: cast(SDL_Keycode) SDL_KeyCode.SDLK_w;
SDLK_x :: cast(SDL_Keycode) SDL_KeyCode.SDLK_x;
SDLK_y :: cast(SDL_Keycode) SDL_KeyCode.SDLK_y;
SDLK_z :: cast(SDL_Keycode) SDL_KeyCode.SDLK_z;
SDLK_CAPSLOCK :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CAPSLOCK;
SDLK_F1 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F1;
SDLK_F2 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F2;
SDLK_F3 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F3;
SDLK_F4 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F4;
SDLK_F5 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F5;
SDLK_F6 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F6;
SDLK_F7 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F7;
SDLK_F8 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F8;
SDLK_F9 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F9;
SDLK_F10 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F10;
SDLK_F11 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F11;
SDLK_F12 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F12;
SDLK_PRINTSCREEN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PRINTSCREEN;
SDLK_SCROLLLOCK :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SCROLLLOCK;
SDLK_PAUSE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PAUSE;
SDLK_INSERT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_INSERT;
SDLK_HOME :: cast(SDL_Keycode) SDL_KeyCode.SDLK_HOME;
SDLK_PAGEUP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PAGEUP;
SDLK_DELETE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_DELETE;
SDLK_END :: cast(SDL_Keycode) SDL_KeyCode.SDLK_END;
SDLK_PAGEDOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PAGEDOWN;
SDLK_RIGHT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RIGHT;
SDLK_LEFT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LEFT;
SDLK_DOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_DOWN;
SDLK_UP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_UP;
SDLK_NUMLOCKCLEAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_NUMLOCKCLEAR;
SDLK_KP_DIVIDE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_DIVIDE;
SDLK_KP_MULTIPLY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MULTIPLY;
SDLK_KP_MINUS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MINUS;
SDLK_KP_PLUS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_PLUS;
SDLK_KP_ENTER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_ENTER;
SDLK_KP_1 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_1;
SDLK_KP_2 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_2;
SDLK_KP_3 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_3;
SDLK_KP_4 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_4;
SDLK_KP_5 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_5;
SDLK_KP_6 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_6;
SDLK_KP_7 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_7;
SDLK_KP_8 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_8;
SDLK_KP_9 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_9;
SDLK_KP_0 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_0;
SDLK_KP_PERIOD :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_PERIOD;
SDLK_APPLICATION :: cast(SDL_Keycode) SDL_KeyCode.SDLK_APPLICATION;
SDLK_POWER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_POWER;
SDLK_KP_EQUALS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_EQUALS;
SDLK_F13 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F13;
SDLK_F14 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F14;
SDLK_F15 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F15;
SDLK_F16 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F16;
SDLK_F17 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F17;
SDLK_F18 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F18;
SDLK_F19 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F19;
SDLK_F20 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F20;
SDLK_F21 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F21;
SDLK_F22 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F22;
SDLK_F23 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F23;
SDLK_F24 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_F24;
SDLK_EXECUTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_EXECUTE;
SDLK_HELP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_HELP;
SDLK_MENU :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MENU;
SDLK_SELECT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SELECT;
SDLK_STOP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_STOP;
SDLK_AGAIN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AGAIN;
SDLK_UNDO :: cast(SDL_Keycode) SDL_KeyCode.SDLK_UNDO;
SDLK_CUT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CUT;
SDLK_COPY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_COPY;
SDLK_PASTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PASTE;
SDLK_FIND :: cast(SDL_Keycode) SDL_KeyCode.SDLK_FIND;
SDLK_MUTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MUTE;
SDLK_VOLUMEUP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_VOLUMEUP;
SDLK_VOLUMEDOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_VOLUMEDOWN;
SDLK_KP_COMMA :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_COMMA;
SDLK_KP_EQUALSAS400 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_EQUALSAS400;
SDLK_ALTERASE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_ALTERASE;
SDLK_SYSREQ :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SYSREQ;
SDLK_CANCEL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CANCEL;
SDLK_CLEAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CLEAR;
SDLK_PRIOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_PRIOR;
SDLK_RETURN2 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RETURN2;
SDLK_SEPARATOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SEPARATOR;
SDLK_OUT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_OUT;
SDLK_OPER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_OPER;
SDLK_CLEARAGAIN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CLEARAGAIN;
SDLK_CRSEL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CRSEL;
SDLK_EXSEL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_EXSEL;
SDLK_KP_00 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_00;
SDLK_KP_000 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_000;
SDLK_THOUSANDSSEPARATOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_THOUSANDSSEPARATOR;
SDLK_DECIMALSEPARATOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_DECIMALSEPARATOR;
SDLK_CURRENCYUNIT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CURRENCYUNIT;
SDLK_CURRENCYSUBUNIT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CURRENCYSUBUNIT;
SDLK_KP_LEFTPAREN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_LEFTPAREN;
SDLK_KP_RIGHTPAREN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_RIGHTPAREN;
SDLK_KP_LEFTBRACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_LEFTBRACE;
SDLK_KP_RIGHTBRACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_RIGHTBRACE;
SDLK_KP_TAB :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_TAB;
SDLK_KP_BACKSPACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_BACKSPACE;
SDLK_KP_A :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_A;
SDLK_KP_B :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_B;
SDLK_KP_C :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_C;
SDLK_KP_D :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_D;
SDLK_KP_E :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_E;
SDLK_KP_F :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_F;
SDLK_KP_XOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_XOR;
SDLK_KP_POWER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_POWER;
SDLK_KP_PERCENT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_PERCENT;
SDLK_KP_LESS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_LESS;
SDLK_KP_GREATER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_GREATER;
SDLK_KP_AMPERSAND :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_AMPERSAND;
SDLK_KP_DBLAMPERSAND :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_DBLAMPERSAND;
SDLK_KP_VERTICALBAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_VERTICALBAR;
SDLK_KP_DBLVERTICALBAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_DBLVERTICALBAR;
SDLK_KP_COLON :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_COLON;
SDLK_KP_HASH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_HASH;
SDLK_KP_SPACE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_SPACE;
SDLK_KP_AT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_AT;
SDLK_KP_EXCLAM :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_EXCLAM;
SDLK_KP_MEMSTORE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMSTORE;
SDLK_KP_MEMRECALL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMRECALL;
SDLK_KP_MEMCLEAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMCLEAR;
SDLK_KP_MEMADD :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMADD;
SDLK_KP_MEMSUBTRACT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMSUBTRACT;
SDLK_KP_MEMMULTIPLY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMMULTIPLY;
SDLK_KP_MEMDIVIDE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_MEMDIVIDE;
SDLK_KP_PLUSMINUS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_PLUSMINUS;
SDLK_KP_CLEAR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_CLEAR;
SDLK_KP_CLEARENTRY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_CLEARENTRY;
SDLK_KP_BINARY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_BINARY;
SDLK_KP_OCTAL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_OCTAL;
SDLK_KP_DECIMAL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_DECIMAL;
SDLK_KP_HEXADECIMAL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KP_HEXADECIMAL;
SDLK_LCTRL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LCTRL;
SDLK_LSHIFT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LSHIFT;
SDLK_LALT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LALT;
SDLK_LGUI :: cast(SDL_Keycode) SDL_KeyCode.SDLK_LGUI;
SDLK_RCTRL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RCTRL;
SDLK_RSHIFT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RSHIFT;
SDLK_RALT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RALT;
SDLK_RGUI :: cast(SDL_Keycode) SDL_KeyCode.SDLK_RGUI;
SDLK_MODE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MODE;
SDLK_AUDIONEXT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIONEXT;
SDLK_AUDIOPREV :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOPREV;
SDLK_AUDIOSTOP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOSTOP;
SDLK_AUDIOPLAY :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOPLAY;
SDLK_AUDIOMUTE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOMUTE;
SDLK_MEDIASELECT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MEDIASELECT;
SDLK_WWW :: cast(SDL_Keycode) SDL_KeyCode.SDLK_WWW;
SDLK_MAIL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_MAIL;
SDLK_CALCULATOR :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CALCULATOR;
SDLK_COMPUTER :: cast(SDL_Keycode) SDL_KeyCode.SDLK_COMPUTER;
SDLK_AC_SEARCH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_SEARCH;
SDLK_AC_HOME :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_HOME;
SDLK_AC_BACK :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_BACK;
SDLK_AC_FORWARD :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_FORWARD;
SDLK_AC_STOP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_STOP;
SDLK_AC_REFRESH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_REFRESH;
SDLK_AC_BOOKMARKS :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AC_BOOKMARKS;
SDLK_BRIGHTNESSDOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_BRIGHTNESSDOWN;
SDLK_BRIGHTNESSUP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_BRIGHTNESSUP;
SDLK_DISPLAYSWITCH :: cast(SDL_Keycode) SDL_KeyCode.SDLK_DISPLAYSWITCH;
SDLK_KBDILLUMTOGGLE :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KBDILLUMTOGGLE;
SDLK_KBDILLUMDOWN :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KBDILLUMDOWN;
SDLK_KBDILLUMUP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_KBDILLUMUP;
SDLK_EJECT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_EJECT;
SDLK_SLEEP :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SLEEP;
SDLK_APP1 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_APP1;
SDLK_APP2 :: cast(SDL_Keycode) SDL_KeyCode.SDLK_APP2;
SDLK_AUDIOREWIND :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOREWIND;
SDLK_AUDIOFASTFORWARD :: cast(SDL_Keycode) SDL_KeyCode.SDLK_AUDIOFASTFORWARD;
SDLK_SOFTLEFT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SOFTLEFT;
SDLK_SOFTRIGHT :: cast(SDL_Keycode) SDL_KeyCode.SDLK_SOFTRIGHT;
SDLK_CALL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_CALL;
SDLK_ENDCALL :: cast(SDL_Keycode) SDL_KeyCode.SDLK_ENDCALL;
KMOD_NONE :: SDL_Keymod.KMOD_NONE;
KMOD_LSHIFT :: SDL_Keymod.KMOD_LSHIFT;
KMOD_RSHIFT :: SDL_Keymod.KMOD_RSHIFT;
KMOD_LCTRL :: SDL_Keymod.KMOD_LCTRL;
KMOD_RCTRL :: SDL_Keymod.KMOD_RCTRL;
KMOD_LALT :: SDL_Keymod.KMOD_LALT;
KMOD_RALT :: SDL_Keymod.KMOD_RALT;
KMOD_LGUI :: SDL_Keymod.KMOD_LGUI;
KMOD_RGUI :: SDL_Keymod.KMOD_RGUI;
KMOD_NUM :: SDL_Keymod.KMOD_NUM;
KMOD_CAPS :: SDL_Keymod.KMOD_CAPS;
KMOD_MODE :: SDL_Keymod.KMOD_MODE;
KMOD_SCROLL :: SDL_Keymod.KMOD_SCROLL;
KMOD_CTRL :: SDL_Keymod.KMOD_CTRL;
KMOD_SHIFT :: SDL_Keymod.KMOD_SHIFT;
KMOD_ALT :: SDL_Keymod.KMOD_ALT;
KMOD_GUI :: SDL_Keymod.KMOD_GUI;
KMOD_RESERVED :: SDL_Keymod.KMOD_RESERVED;
SDL_SYSTEM_CURSOR_ARROW :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_ARROW;
SDL_SYSTEM_CURSOR_IBEAM :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_IBEAM;
SDL_SYSTEM_CURSOR_WAIT :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_WAIT;
SDL_SYSTEM_CURSOR_CROSSHAIR :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_CROSSHAIR;
SDL_SYSTEM_CURSOR_WAITARROW :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_WAITARROW;
SDL_SYSTEM_CURSOR_SIZENWSE :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_SIZENWSE;
SDL_SYSTEM_CURSOR_SIZENESW :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_SIZENESW;
SDL_SYSTEM_CURSOR_SIZEWE :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_SIZEWE;
SDL_SYSTEM_CURSOR_SIZENS :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_SIZENS;
SDL_SYSTEM_CURSOR_SIZEALL :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_SIZEALL;
SDL_SYSTEM_CURSOR_NO :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_NO;
SDL_SYSTEM_CURSOR_HAND :: SDL_SystemCursor.SDL_SYSTEM_CURSOR_HAND;
SDL_NUM_SYSTEM_CURSORS :: SDL_SystemCursor.SDL_NUM_SYSTEM_CURSORS;
SDL_MOUSEWHEEL_NORMAL :: SDL_MouseWheelDirection.SDL_MOUSEWHEEL_NORMAL;
SDL_MOUSEWHEEL_FLIPPED :: SDL_MouseWheelDirection.SDL_MOUSEWHEEL_FLIPPED;
SDL_JOYSTICK_TYPE_UNKNOWN :: SDL_JoystickType.SDL_JOYSTICK_TYPE_UNKNOWN;
SDL_JOYSTICK_TYPE_GAMECONTROLLER :: SDL_JoystickType.SDL_JOYSTICK_TYPE_GAMECONTROLLER;
SDL_JOYSTICK_TYPE_WHEEL :: SDL_JoystickType.SDL_JOYSTICK_TYPE_WHEEL;
SDL_JOYSTICK_TYPE_ARCADE_STICK :: SDL_JoystickType.SDL_JOYSTICK_TYPE_ARCADE_STICK;
SDL_JOYSTICK_TYPE_FLIGHT_STICK :: SDL_JoystickType.SDL_JOYSTICK_TYPE_FLIGHT_STICK;
SDL_JOYSTICK_TYPE_DANCE_PAD :: SDL_JoystickType.SDL_JOYSTICK_TYPE_DANCE_PAD;
SDL_JOYSTICK_TYPE_GUITAR :: SDL_JoystickType.SDL_JOYSTICK_TYPE_GUITAR;
SDL_JOYSTICK_TYPE_DRUM_KIT :: SDL_JoystickType.SDL_JOYSTICK_TYPE_DRUM_KIT;
SDL_JOYSTICK_TYPE_ARCADE_PAD :: SDL_JoystickType.SDL_JOYSTICK_TYPE_ARCADE_PAD;
SDL_JOYSTICK_TYPE_THROTTLE :: SDL_JoystickType.SDL_JOYSTICK_TYPE_THROTTLE;
SDL_JOYSTICK_POWER_UNKNOWN :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_UNKNOWN;
SDL_JOYSTICK_POWER_EMPTY :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_EMPTY;
SDL_JOYSTICK_POWER_LOW :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_LOW;
SDL_JOYSTICK_POWER_MEDIUM :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_MEDIUM;
SDL_JOYSTICK_POWER_FULL :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_FULL;
SDL_JOYSTICK_POWER_WIRED :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_WIRED;
SDL_JOYSTICK_POWER_MAX :: SDL_JoystickPowerLevel.SDL_JOYSTICK_POWER_MAX;
SDL_SENSOR_INVALID :: SDL_SensorType.SDL_SENSOR_INVALID;
SDL_SENSOR_UNKNOWN :: SDL_SensorType.SDL_SENSOR_UNKNOWN;
SDL_SENSOR_ACCEL :: SDL_SensorType.SDL_SENSOR_ACCEL;
SDL_SENSOR_GYRO :: SDL_SensorType.SDL_SENSOR_GYRO;
SDL_SENSOR_ACCEL_L :: SDL_SensorType.SDL_SENSOR_ACCEL_L;
SDL_SENSOR_GYRO_L :: SDL_SensorType.SDL_SENSOR_GYRO_L;
SDL_SENSOR_ACCEL_R :: SDL_SensorType.SDL_SENSOR_ACCEL_R;
SDL_SENSOR_GYRO_R :: SDL_SensorType.SDL_SENSOR_GYRO_R;
SDL_CONTROLLER_TYPE_UNKNOWN :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_UNKNOWN;
SDL_CONTROLLER_TYPE_XBOX360 :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_XBOX360;
SDL_CONTROLLER_TYPE_XBOXONE :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_XBOXONE;
SDL_CONTROLLER_TYPE_PS3 :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_PS3;
SDL_CONTROLLER_TYPE_PS4 :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_PS4;
SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_PRO :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_PRO;
SDL_CONTROLLER_TYPE_VIRTUAL :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_VIRTUAL;
SDL_CONTROLLER_TYPE_PS5 :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_PS5;
SDL_CONTROLLER_TYPE_AMAZON_LUNA :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_AMAZON_LUNA;
SDL_CONTROLLER_TYPE_GOOGLE_STADIA :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_GOOGLE_STADIA;
SDL_CONTROLLER_TYPE_NVIDIA_SHIELD :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_NVIDIA_SHIELD;
SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_LEFT :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_LEFT;
SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_RIGHT :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_RIGHT;
SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_PAIR :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_NINTENDO_SWITCH_JOYCON_PAIR;
SDL_CONTROLLER_TYPE_MAX :: SDL_GameControllerType.SDL_CONTROLLER_TYPE_MAX;
SDL_CONTROLLER_BINDTYPE_NONE :: SDL_GameControllerBindType.SDL_CONTROLLER_BINDTYPE_NONE;
SDL_CONTROLLER_BINDTYPE_BUTTON :: SDL_GameControllerBindType.SDL_CONTROLLER_BINDTYPE_BUTTON;
SDL_CONTROLLER_BINDTYPE_AXIS :: SDL_GameControllerBindType.SDL_CONTROLLER_BINDTYPE_AXIS;
SDL_CONTROLLER_BINDTYPE_HAT :: SDL_GameControllerBindType.SDL_CONTROLLER_BINDTYPE_HAT;
SDL_CONTROLLER_AXIS_INVALID :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_INVALID;
SDL_CONTROLLER_AXIS_LEFTX :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_LEFTX;
SDL_CONTROLLER_AXIS_LEFTY :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_LEFTY;
SDL_CONTROLLER_AXIS_RIGHTX :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_RIGHTX;
SDL_CONTROLLER_AXIS_RIGHTY :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_RIGHTY;
SDL_CONTROLLER_AXIS_TRIGGERLEFT :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_TRIGGERLEFT;
SDL_CONTROLLER_AXIS_TRIGGERRIGHT :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_TRIGGERRIGHT;
SDL_CONTROLLER_AXIS_MAX :: SDL_GameControllerAxis.SDL_CONTROLLER_AXIS_MAX;
SDL_CONTROLLER_BUTTON_INVALID :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_INVALID;
SDL_CONTROLLER_BUTTON_A :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_A;
SDL_CONTROLLER_BUTTON_B :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_B;
SDL_CONTROLLER_BUTTON_X :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_X;
SDL_CONTROLLER_BUTTON_Y :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_Y;
SDL_CONTROLLER_BUTTON_BACK :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_BACK;
SDL_CONTROLLER_BUTTON_GUIDE :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_GUIDE;
SDL_CONTROLLER_BUTTON_START :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_START;
SDL_CONTROLLER_BUTTON_LEFTSTICK :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_LEFTSTICK;
SDL_CONTROLLER_BUTTON_RIGHTSTICK :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_RIGHTSTICK;
SDL_CONTROLLER_BUTTON_LEFTSHOULDER :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_LEFTSHOULDER;
SDL_CONTROLLER_BUTTON_RIGHTSHOULDER :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_RIGHTSHOULDER;
SDL_CONTROLLER_BUTTON_DPAD_UP :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_DPAD_UP;
SDL_CONTROLLER_BUTTON_DPAD_DOWN :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_DPAD_DOWN;
SDL_CONTROLLER_BUTTON_DPAD_LEFT :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_DPAD_LEFT;
SDL_CONTROLLER_BUTTON_DPAD_RIGHT :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_DPAD_RIGHT;
SDL_CONTROLLER_BUTTON_MISC1 :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_MISC1;
SDL_CONTROLLER_BUTTON_PADDLE1 :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_PADDLE1;
SDL_CONTROLLER_BUTTON_PADDLE2 :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_PADDLE2;
SDL_CONTROLLER_BUTTON_PADDLE3 :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_PADDLE3;
SDL_CONTROLLER_BUTTON_PADDLE4 :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_PADDLE4;
SDL_CONTROLLER_BUTTON_TOUCHPAD :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_TOUCHPAD;
SDL_CONTROLLER_BUTTON_MAX :: SDL_GameControllerButton.SDL_CONTROLLER_BUTTON_MAX;
SDL_TOUCH_DEVICE_INVALID :: SDL_TouchDeviceType.SDL_TOUCH_DEVICE_INVALID;
SDL_TOUCH_DEVICE_DIRECT :: SDL_TouchDeviceType.SDL_TOUCH_DEVICE_DIRECT;
SDL_TOUCH_DEVICE_INDIRECT_ABSOLUTE :: SDL_TouchDeviceType.SDL_TOUCH_DEVICE_INDIRECT_ABSOLUTE;
SDL_TOUCH_DEVICE_INDIRECT_RELATIVE :: SDL_TouchDeviceType.SDL_TOUCH_DEVICE_INDIRECT_RELATIVE;
SDL_FIRSTEVENT :: cast(Uint32) SDL_EventType.SDL_FIRSTEVENT;
SDL_QUIT :: cast(Uint32) SDL_EventType.SDL_QUIT;
SDL_APP_TERMINATING :: cast(Uint32) SDL_EventType.SDL_APP_TERMINATING;
SDL_APP_LOWMEMORY :: cast(Uint32) SDL_EventType.SDL_APP_LOWMEMORY;
SDL_APP_WILLENTERBACKGROUND :: cast(Uint32) SDL_EventType.SDL_APP_WILLENTERBACKGROUND;
SDL_APP_DIDENTERBACKGROUND :: cast(Uint32) SDL_EventType.SDL_APP_DIDENTERBACKGROUND;
SDL_APP_WILLENTERFOREGROUND :: cast(Uint32) SDL_EventType.SDL_APP_WILLENTERFOREGROUND;
SDL_APP_DIDENTERFOREGROUND :: cast(Uint32) SDL_EventType.SDL_APP_DIDENTERFOREGROUND;
SDL_LOCALECHANGED :: cast(Uint32) SDL_EventType.SDL_LOCALECHANGED;
SDL_DISPLAYEVENT :: cast(Uint32) SDL_EventType.SDL_DISPLAYEVENT;
SDL_WINDOWEVENT :: cast(Uint32) SDL_EventType.SDL_WINDOWEVENT;
SDL_SYSWMEVENT :: cast(Uint32) SDL_EventType.SDL_SYSWMEVENT;
SDL_KEYDOWN :: cast(Uint32) SDL_EventType.SDL_KEYDOWN;
SDL_KEYUP :: cast(Uint32) SDL_EventType.SDL_KEYUP;
SDL_TEXTEDITING :: cast(Uint32) SDL_EventType.SDL_TEXTEDITING;
SDL_TEXTINPUT :: cast(Uint32) SDL_EventType.SDL_TEXTINPUT;
SDL_KEYMAPCHANGED :: cast(Uint32) SDL_EventType.SDL_KEYMAPCHANGED;
SDL_TEXTEDITING_EXT :: cast(Uint32) SDL_EventType.SDL_TEXTEDITING_EXT;
SDL_MOUSEMOTION :: cast(Uint32) SDL_EventType.SDL_MOUSEMOTION;
SDL_MOUSEBUTTONDOWN :: cast(Uint32) SDL_EventType.SDL_MOUSEBUTTONDOWN;
SDL_MOUSEBUTTONUP :: cast(Uint32) SDL_EventType.SDL_MOUSEBUTTONUP;
SDL_MOUSEWHEEL :: cast(Uint32) SDL_EventType.SDL_MOUSEWHEEL;
SDL_JOYAXISMOTION :: cast(Uint32) SDL_EventType.SDL_JOYAXISMOTION;
SDL_JOYBALLMOTION :: cast(Uint32) SDL_EventType.SDL_JOYBALLMOTION;
SDL_JOYHATMOTION :: cast(Uint32) SDL_EventType.SDL_JOYHATMOTION;
SDL_JOYBUTTONDOWN :: cast(Uint32) SDL_EventType.SDL_JOYBUTTONDOWN;
SDL_JOYBUTTONUP :: cast(Uint32) SDL_EventType.SDL_JOYBUTTONUP;
SDL_JOYDEVICEADDED :: cast(Uint32) SDL_EventType.SDL_JOYDEVICEADDED;
SDL_JOYDEVICEREMOVED :: cast(Uint32) SDL_EventType.SDL_JOYDEVICEREMOVED;
SDL_JOYBATTERYUPDATED :: cast(Uint32) SDL_EventType.SDL_JOYBATTERYUPDATED;
SDL_CONTROLLERAXISMOTION :: cast(Uint32) SDL_EventType.SDL_CONTROLLERAXISMOTION;
SDL_CONTROLLERBUTTONDOWN :: cast(Uint32) SDL_EventType.SDL_CONTROLLERBUTTONDOWN;
SDL_CONTROLLERBUTTONUP :: cast(Uint32) SDL_EventType.SDL_CONTROLLERBUTTONUP;
SDL_CONTROLLERDEVICEADDED :: cast(Uint32) SDL_EventType.SDL_CONTROLLERDEVICEADDED;
SDL_CONTROLLERDEVICEREMOVED :: cast(Uint32) SDL_EventType.SDL_CONTROLLERDEVICEREMOVED;
SDL_CONTROLLERDEVICEREMAPPED :: cast(Uint32) SDL_EventType.SDL_CONTROLLERDEVICEREMAPPED;
SDL_CONTROLLERTOUCHPADDOWN :: cast(Uint32) SDL_EventType.SDL_CONTROLLERTOUCHPADDOWN;
SDL_CONTROLLERTOUCHPADMOTION :: cast(Uint32) SDL_EventType.SDL_CONTROLLERTOUCHPADMOTION;
SDL_CONTROLLERTOUCHPADUP :: cast(Uint32) SDL_EventType.SDL_CONTROLLERTOUCHPADUP;
SDL_CONTROLLERSENSORUPDATE :: cast(Uint32) SDL_EventType.SDL_CONTROLLERSENSORUPDATE;
SDL_CONTROLLERUPDATECOMPLETE_RESERVED_FOR_SDL3 :: cast(Uint32) SDL_EventType.SDL_CONTROLLERUPDATECOMPLETE_RESERVED_FOR_SDL3;
SDL_CONTROLLERSTEAMHANDLEUPDATED :: cast(Uint32) SDL_EventType.SDL_CONTROLLERSTEAMHANDLEUPDATED;
SDL_FINGERDOWN :: cast(Uint32) SDL_EventType.SDL_FINGERDOWN;
SDL_FINGERUP :: cast(Uint32) SDL_EventType.SDL_FINGERUP;
SDL_FINGERMOTION :: cast(Uint32) SDL_EventType.SDL_FINGERMOTION;
SDL_DOLLARGESTURE :: cast(Uint32) SDL_EventType.SDL_DOLLARGESTURE;
SDL_DOLLARRECORD :: cast(Uint32) SDL_EventType.SDL_DOLLARRECORD;
SDL_MULTIGESTURE :: cast(Uint32) SDL_EventType.SDL_MULTIGESTURE;
SDL_CLIPBOARDUPDATE :: cast(Uint32) SDL_EventType.SDL_CLIPBOARDUPDATE;
SDL_DROPFILE :: cast(Uint32) SDL_EventType.SDL_DROPFILE;
SDL_DROPTEXT :: cast(Uint32) SDL_EventType.SDL_DROPTEXT;
SDL_DROPBEGIN :: cast(Uint32) SDL_EventType.SDL_DROPBEGIN;
SDL_DROPCOMPLETE :: cast(Uint32) SDL_EventType.SDL_DROPCOMPLETE;
SDL_AUDIODEVICEADDED :: cast(Uint32) SDL_EventType.SDL_AUDIODEVICEADDED;
SDL_AUDIODEVICEREMOVED :: cast(Uint32) SDL_EventType.SDL_AUDIODEVICEREMOVED;
SDL_SENSORUPDATE :: cast(Uint32) SDL_EventType.SDL_SENSORUPDATE;
SDL_RENDER_TARGETS_RESET :: cast(Uint32) SDL_EventType.SDL_RENDER_TARGETS_RESET;
SDL_RENDER_DEVICE_RESET :: cast(Uint32) SDL_EventType.SDL_RENDER_DEVICE_RESET;
SDL_POLLSENTINEL :: cast(Uint32) SDL_EventType.SDL_POLLSENTINEL;
SDL_USEREVENT :: cast(Uint32) SDL_EventType.SDL_USEREVENT;
SDL_LASTEVENT :: cast(Uint32) SDL_EventType.SDL_LASTEVENT;
SDL_ADDEVENT :: SDL_eventaction.SDL_ADDEVENT;
SDL_PEEKEVENT :: SDL_eventaction.SDL_PEEKEVENT;
SDL_GETEVENT :: SDL_eventaction.SDL_GETEVENT;
SDL_HINT_DEFAULT :: SDL_HintPriority.SDL_HINT_DEFAULT;
SDL_HINT_NORMAL :: SDL_HintPriority.SDL_HINT_NORMAL;
SDL_HINT_OVERRIDE :: SDL_HintPriority.SDL_HINT_OVERRIDE;
SDL_LOG_CATEGORY_APPLICATION :: SDL_LogCategory.SDL_LOG_CATEGORY_APPLICATION;
SDL_LOG_CATEGORY_ERROR :: SDL_LogCategory.SDL_LOG_CATEGORY_ERROR;
SDL_LOG_CATEGORY_ASSERT :: SDL_LogCategory.SDL_LOG_CATEGORY_ASSERT;
SDL_LOG_CATEGORY_SYSTEM :: SDL_LogCategory.SDL_LOG_CATEGORY_SYSTEM;
SDL_LOG_CATEGORY_AUDIO :: SDL_LogCategory.SDL_LOG_CATEGORY_AUDIO;
SDL_LOG_CATEGORY_VIDEO :: SDL_LogCategory.SDL_LOG_CATEGORY_VIDEO;
SDL_LOG_CATEGORY_RENDER :: SDL_LogCategory.SDL_LOG_CATEGORY_RENDER;
SDL_LOG_CATEGORY_INPUT :: SDL_LogCategory.SDL_LOG_CATEGORY_INPUT;
SDL_LOG_CATEGORY_TEST :: SDL_LogCategory.SDL_LOG_CATEGORY_TEST;
SDL_LOG_CATEGORY_RESERVED1 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED1;
SDL_LOG_CATEGORY_RESERVED2 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED2;
SDL_LOG_CATEGORY_RESERVED3 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED3;
SDL_LOG_CATEGORY_RESERVED4 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED4;
SDL_LOG_CATEGORY_RESERVED5 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED5;
SDL_LOG_CATEGORY_RESERVED6 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED6;
SDL_LOG_CATEGORY_RESERVED7 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED7;
SDL_LOG_CATEGORY_RESERVED8 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED8;
SDL_LOG_CATEGORY_RESERVED9 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED9;
SDL_LOG_CATEGORY_RESERVED10 :: SDL_LogCategory.SDL_LOG_CATEGORY_RESERVED10;
SDL_LOG_CATEGORY_CUSTOM :: SDL_LogCategory.SDL_LOG_CATEGORY_CUSTOM;
SDL_LOG_PRIORITY_VERBOSE :: SDL_LogPriority.SDL_LOG_PRIORITY_VERBOSE;
SDL_LOG_PRIORITY_DEBUG :: SDL_LogPriority.SDL_LOG_PRIORITY_DEBUG;
SDL_LOG_PRIORITY_INFO :: SDL_LogPriority.SDL_LOG_PRIORITY_INFO;
SDL_LOG_PRIORITY_WARN :: SDL_LogPriority.SDL_LOG_PRIORITY_WARN;
SDL_LOG_PRIORITY_ERROR :: SDL_LogPriority.SDL_LOG_PRIORITY_ERROR;
SDL_LOG_PRIORITY_CRITICAL :: SDL_LogPriority.SDL_LOG_PRIORITY_CRITICAL;
SDL_NUM_LOG_PRIORITIES :: SDL_LogPriority.SDL_NUM_LOG_PRIORITIES;
SDL_MESSAGEBOX_ERROR :: SDL_MessageBoxFlags.SDL_MESSAGEBOX_ERROR;
SDL_MESSAGEBOX_WARNING :: SDL_MessageBoxFlags.SDL_MESSAGEBOX_WARNING;
SDL_MESSAGEBOX_INFORMATION :: SDL_MessageBoxFlags.SDL_MESSAGEBOX_INFORMATION;
SDL_MESSAGEBOX_BUTTONS_LEFT_TO_RIGHT :: SDL_MessageBoxFlags.SDL_MESSAGEBOX_BUTTONS_LEFT_TO_RIGHT;
SDL_MESSAGEBOX_BUTTONS_RIGHT_TO_LEFT :: SDL_MessageBoxFlags.SDL_MESSAGEBOX_BUTTONS_RIGHT_TO_LEFT;
SDL_MESSAGEBOX_BUTTON_RETURNKEY_DEFAULT :: SDL_MessageBoxButtonFlags.SDL_MESSAGEBOX_BUTTON_RETURNKEY_DEFAULT;
SDL_MESSAGEBOX_BUTTON_ESCAPEKEY_DEFAULT :: SDL_MessageBoxButtonFlags.SDL_MESSAGEBOX_BUTTON_ESCAPEKEY_DEFAULT;
SDL_MESSAGEBOX_COLOR_BACKGROUND :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_BACKGROUND;
SDL_MESSAGEBOX_COLOR_TEXT :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_TEXT;
SDL_MESSAGEBOX_COLOR_BUTTON_BORDER :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_BUTTON_BORDER;
SDL_MESSAGEBOX_COLOR_BUTTON_BACKGROUND :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_BUTTON_BACKGROUND;
SDL_MESSAGEBOX_COLOR_BUTTON_SELECTED :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_BUTTON_SELECTED;
SDL_MESSAGEBOX_COLOR_MAX :: SDL_MessageBoxColorType.SDL_MESSAGEBOX_COLOR_MAX;
SDL_POWERSTATE_UNKNOWN :: SDL_PowerState.SDL_POWERSTATE_UNKNOWN;
SDL_POWERSTATE_ON_BATTERY :: SDL_PowerState.SDL_POWERSTATE_ON_BATTERY;
SDL_POWERSTATE_NO_BATTERY :: SDL_PowerState.SDL_POWERSTATE_NO_BATTERY;
SDL_POWERSTATE_CHARGING :: SDL_PowerState.SDL_POWERSTATE_CHARGING;
SDL_POWERSTATE_CHARGED :: SDL_PowerState.SDL_POWERSTATE_CHARGED;
SDL_RENDERER_SOFTWARE :: SDL_RendererFlags.SDL_RENDERER_SOFTWARE;
SDL_RENDERER_ACCELERATED :: SDL_RendererFlags.SDL_RENDERER_ACCELERATED;
SDL_RENDERER_PRESENTVSYNC :: SDL_RendererFlags.SDL_RENDERER_PRESENTVSYNC;
SDL_RENDERER_TARGETTEXTURE :: SDL_RendererFlags.SDL_RENDERER_TARGETTEXTURE;
SDL_ScaleModeNearest :: SDL_ScaleMode.SDL_ScaleModeNearest;
SDL_ScaleModeLinear :: SDL_ScaleMode.SDL_ScaleModeLinear;
SDL_ScaleModeBest :: SDL_ScaleMode.SDL_ScaleModeBest;
SDL_TEXTUREACCESS_STATIC :: SDL_TextureAccess.SDL_TEXTUREACCESS_STATIC;
SDL_TEXTUREACCESS_STREAMING :: SDL_TextureAccess.SDL_TEXTUREACCESS_STREAMING;
SDL_TEXTUREACCESS_TARGET :: SDL_TextureAccess.SDL_TEXTUREACCESS_TARGET;
SDL_TEXTUREMODULATE_NONE :: SDL_TextureModulate.SDL_TEXTUREMODULATE_NONE;
SDL_TEXTUREMODULATE_COLOR :: SDL_TextureModulate.SDL_TEXTUREMODULATE_COLOR;
SDL_TEXTUREMODULATE_ALPHA :: SDL_TextureModulate.SDL_TEXTUREMODULATE_ALPHA;
SDL_FLIP_NONE :: SDL_RendererFlip.SDL_FLIP_NONE;
SDL_FLIP_HORIZONTAL :: SDL_RendererFlip.SDL_FLIP_HORIZONTAL;
SDL_FLIP_VERTICAL :: SDL_RendererFlip.SDL_FLIP_VERTICAL;
ShapeModeDefault :: WindowShapeMode.ShapeModeDefault;
ShapeModeBinarizeAlpha :: WindowShapeMode.ShapeModeBinarizeAlpha;
ShapeModeReverseBinarizeAlpha :: WindowShapeMode.ShapeModeReverseBinarizeAlpha;
ShapeModeColorKey :: WindowShapeMode.ShapeModeColorKey;
#if OS == .LINUX {
XOMOrientation_LTR_TTB :: XOrientation.XOMOrientation_LTR_TTB;
XOMOrientation_RTL_TTB :: XOrientation.XOMOrientation_RTL_TTB;
XOMOrientation_TTB_LTR :: XOrientation.XOMOrientation_TTB_LTR;
XOMOrientation_TTB_RTL :: XOrientation.XOMOrientation_TTB_RTL;
XOMOrientation_Context :: XOrientation.XOMOrientation_Context;
XIMForwardChar :: XIMCaretDirection.XIMForwardChar;
XIMBackwardChar :: XIMCaretDirection.XIMBackwardChar;
XIMForwardWord :: XIMCaretDirection.XIMForwardWord;
XIMBackwardWord :: XIMCaretDirection.XIMBackwardWord;
XIMCaretUp :: XIMCaretDirection.XIMCaretUp;
XIMCaretDown :: XIMCaretDirection.XIMCaretDown;
XIMNextLine :: XIMCaretDirection.XIMNextLine;
XIMPreviousLine :: XIMCaretDirection.XIMPreviousLine;
XIMLineStart :: XIMCaretDirection.XIMLineStart;
XIMLineEnd :: XIMCaretDirection.XIMLineEnd;
XIMAbsolutePosition :: XIMCaretDirection.XIMAbsolutePosition;
XIMDontChange :: XIMCaretDirection.XIMDontChange;
XIMIsInvisible :: XIMCaretStyle.XIMIsInvisible;
XIMIsPrimary :: XIMCaretStyle.XIMIsPrimary;
XIMIsSecondary :: XIMCaretStyle.XIMIsSecondary;
XIMTextType :: XIMStatusDataType.XIMTextType;
XIMBitmapType :: XIMStatusDataType.XIMBitmapType;
}

SDL_SYSWM_UNKNOWN :: SDL_SYSWM_TYPE.SDL_SYSWM_UNKNOWN;
SDL_SYSWM_WINDOWS :: SDL_SYSWM_TYPE.SDL_SYSWM_WINDOWS;
SDL_SYSWM_X11 :: SDL_SYSWM_TYPE.SDL_SYSWM_X11;
SDL_SYSWM_DIRECTFB :: SDL_SYSWM_TYPE.SDL_SYSWM_DIRECTFB;
SDL_SYSWM_COCOA :: SDL_SYSWM_TYPE.SDL_SYSWM_COCOA;
SDL_SYSWM_UIKIT :: SDL_SYSWM_TYPE.SDL_SYSWM_UIKIT;
SDL_SYSWM_WAYLAND :: SDL_SYSWM_TYPE.SDL_SYSWM_WAYLAND;
SDL_SYSWM_MIR :: SDL_SYSWM_TYPE.SDL_SYSWM_MIR;
SDL_SYSWM_WINRT :: SDL_SYSWM_TYPE.SDL_SYSWM_WINRT;
SDL_SYSWM_ANDROID :: SDL_SYSWM_TYPE.SDL_SYSWM_ANDROID;
SDL_SYSWM_VIVANTE :: SDL_SYSWM_TYPE.SDL_SYSWM_VIVANTE;
SDL_SYSWM_OS2 :: SDL_SYSWM_TYPE.SDL_SYSWM_OS2;
SDL_SYSWM_HAIKU :: SDL_SYSWM_TYPE.SDL_SYSWM_HAIKU;
SDL_SYSWM_KMSDRM :: SDL_SYSWM_TYPE.SDL_SYSWM_KMSDRM;
SDL_SYSWM_RISCOS :: SDL_SYSWM_TYPE.SDL_SYSWM_RISCOS;

// Generated from the system X11 headers. Keep hand-written Xlib macros and
// the Xdnd/GLX layer in sibling files so regeneration cannot erase them.
// See NOTICES.txt for Xlib 1.8.13 and Xorg protocol 2025.1 header credits.

X_PROTOCOL :: 11;
X_PROTOCOL_REVISION :: 0;

None :: 0;

ParentRelative :: 1;

CopyFromParent :: 0;

PointerWindow :: 0;
InputFocus :: 1;

PointerRoot :: 1;

AnyPropertyType :: 0;

AnyKey :: 0;

AnyButton :: 0;

AllTemporary :: 0;

CurrentTime :: 0;

NoSymbol :: 0;

NoEventMask :: 0;
KeyPressMask :: 1 << 0;
KeyReleaseMask :: 1 << 1;
ButtonPressMask :: 1 << 2;
ButtonReleaseMask :: 1 << 3;
EnterWindowMask :: 1 << 4;
LeaveWindowMask :: 1 << 5;
PointerMotionMask :: 1 << 6;
PointerMotionHintMask :: 1 << 7;
Button1MotionMask :: 1 << 8;
Button2MotionMask :: 1 << 9;
Button3MotionMask :: 1 << 10;
Button4MotionMask :: 1 << 11;
Button5MotionMask :: 1 << 12;
ButtonMotionMask :: 1 << 13;
KeymapStateMask :: 1 << 14;
ExposureMask :: 1 << 15;
VisibilityChangeMask :: 1 << 16;
StructureNotifyMask :: 1 << 17;
ResizeRedirectMask :: 1 << 18;
SubstructureNotifyMask :: 1 << 19;
SubstructureRedirectMask :: 1 << 20;
FocusChangeMask :: 1 << 21;
PropertyChangeMask :: 1 << 22;
ColormapChangeMask :: 1 << 23;
OwnerGrabButtonMask :: 1 << 24;

KeyPress :: 2;
KeyRelease :: 3;
ButtonPress :: 4;
ButtonRelease :: 5;
MotionNotify :: 6;
EnterNotify :: 7;
LeaveNotify :: 8;
FocusIn :: 9;
FocusOut :: 10;
KeymapNotify :: 11;
Expose :: 12;
GraphicsExpose :: 13;
NoExpose :: 14;
VisibilityNotify :: 15;
CreateNotify :: 16;
DestroyNotify :: 17;
UnmapNotify :: 18;
MapNotify :: 19;
MapRequest :: 20;
ReparentNotify :: 21;
ConfigureNotify :: 22;
ConfigureRequest :: 23;
GravityNotify :: 24;
ResizeRequest :: 25;
CirculateNotify :: 26;
CirculateRequest :: 27;
PropertyNotify :: 28;
SelectionClear :: 29;
SelectionRequest :: 30;
SelectionNotify :: 31;
ColormapNotify :: 32;
ClientMessage :: 33;
MappingNotify :: 34;
GenericEvent :: 35;
LASTEvent :: 36;

ShiftMask :: 1 << 0;
LockMask :: 1 << 1;
ControlMask :: 1 << 2;
Mod1Mask :: 1 << 3;
Mod2Mask :: 1 << 4;
Mod3Mask :: 1 << 5;
Mod4Mask :: 1 << 6;
Mod5Mask :: 1 << 7;

ShiftMapIndex :: 0;
LockMapIndex :: 1;
ControlMapIndex :: 2;
Mod1MapIndex :: 3;
Mod2MapIndex :: 4;
Mod3MapIndex :: 5;
Mod4MapIndex :: 6;
Mod5MapIndex :: 7;

Button1Mask :: 1 << 8;
Button2Mask :: 1 << 9;
Button3Mask :: 1 << 10;
Button4Mask :: 1 << 11;
Button5Mask :: 1 << 12;

AnyModifier :: 1 << 15;

Button1 :: 1;
Button2 :: 2;
Button3 :: 3;
Button4 :: 4;
Button5 :: 5;

NotifyNormal :: 0;
NotifyGrab :: 1;
NotifyUngrab :: 2;
NotifyWhileGrabbed :: 3;

NotifyHint :: 1;

NotifyAncestor :: 0;
NotifyVirtual :: 1;
NotifyInferior :: 2;
NotifyNonlinear :: 3;
NotifyNonlinearVirtual :: 4;
NotifyPointer :: 5;
NotifyPointerRoot :: 6;
NotifyDetailNone :: 7;

VisibilityUnobscured :: 0;
VisibilityPartiallyObscured :: 1;
VisibilityFullyObscured :: 2;

PlaceOnTop :: 0;
PlaceOnBottom :: 1;

FamilyInternet :: 0;
FamilyDECnet :: 1;
FamilyChaos :: 2;
FamilyInternet6 :: 6;

FamilyServerInterpreted :: 5;

PropertyNewValue :: 0;
PropertyDelete :: 1;

ColormapUninstalled :: 0;
ColormapInstalled :: 1;

GrabModeSync :: 0;
GrabModeAsync :: 1;

GrabSuccess :: 0;
AlreadyGrabbed :: 1;
GrabInvalidTime :: 2;
GrabNotViewable :: 3;
GrabFrozen :: 4;

AsyncPointer :: 0;
SyncPointer :: 1;
ReplayPointer :: 2;
AsyncKeyboard :: 3;
SyncKeyboard :: 4;
ReplayKeyboard :: 5;
AsyncBoth :: 6;
SyncBoth :: 7;

RevertToNone :: cast(s32) None;
RevertToPointerRoot :: cast(s32) PointerRoot;
RevertToParent :: 2;

Success :: 0;
BadRequest :: 1;
BadValue :: 2;
BadWindow :: 3;
BadPixmap :: 4;
BadAtom :: 5;
BadCursor :: 6;
BadFont :: 7;
BadMatch :: 8;
BadDrawable :: 9;
BadAccess :: 10;

BadAlloc :: 11;
BadColor :: 12;
BadGC :: 13;
BadIDChoice :: 14;
BadName :: 15;
BadLength :: 16;
BadImplementation :: 17;

FirstExtensionError :: 128;
LastExtensionError :: 255;

InputOutput :: 1;
InputOnly :: 2;

CWBackPixmap :: 1 << 0;
CWBackPixel :: 1 << 1;
CWBorderPixmap :: 1 << 2;
CWBorderPixel :: 1 << 3;
CWBitGravity :: 1 << 4;
CWWinGravity :: 1 << 5;
CWBackingStore :: 1 << 6;
CWBackingPlanes :: 1 << 7;
CWBackingPixel :: 1 << 8;
CWOverrideRedirect :: 1 << 9;
CWSaveUnder :: 1 << 10;
CWEventMask :: 1 << 11;
CWDontPropagate :: 1 << 12;
CWColormap :: 1 << 13;
CWCursor :: 1 << 14;

CWX :: 1 << 0;
CWY :: 1 << 1;
CWWidth :: 1 << 2;
CWHeight :: 1 << 3;
CWBorderWidth :: 1 << 4;
CWSibling :: 1 << 5;
CWStackMode :: 1 << 6;

ForgetGravity :: 0;
NorthWestGravity :: 1;
NorthGravity :: 2;
NorthEastGravity :: 3;
WestGravity :: 4;
CenterGravity :: 5;
EastGravity :: 6;
SouthWestGravity :: 7;
SouthGravity :: 8;
SouthEastGravity :: 9;
StaticGravity :: 10;

UnmapGravity :: 0;

NotUseful :: 0;
WhenMapped :: 1;
Always :: 2;

IsUnmapped :: 0;
IsUnviewable :: 1;
IsViewable :: 2;

SetModeInsert :: 0;
SetModeDelete :: 1;

DestroyAll :: 0;
RetainPermanent :: 1;
RetainTemporary :: 2;

Above :: 0;
Below :: 1;
TopIf :: 2;
BottomIf :: 3;
Opposite :: 4;

RaiseLowest :: 0;
LowerHighest :: 1;

PropModeReplace :: 0;
PropModePrepend :: 1;
PropModeAppend :: 2;

GXclear :: 0x0;
GXand :: 0x1;
GXandReverse :: 0x2;
GXcopy :: 0x3;
GXandInverted :: 0x4;
GXnoop :: 0x5;
GXxor :: 0x6;
GXor :: 0x7;
GXnor :: 0x8;
GXequiv :: 0x9;
GXinvert :: 0xa;
GXorReverse :: 0xb;
GXcopyInverted :: 0xc;
GXorInverted :: 0xd;
GXnand :: 0xe;
GXset :: 0xf;

LineSolid :: 0;
LineOnOffDash :: 1;
LineDoubleDash :: 2;

CapNotLast :: 0;
CapButt :: 1;
CapRound :: 2;
CapProjecting :: 3;

JoinMiter :: 0;
JoinRound :: 1;
JoinBevel :: 2;

FillSolid :: 0;
FillTiled :: 1;
FillStippled :: 2;
FillOpaqueStippled :: 3;

EvenOddRule :: 0;
WindingRule :: 1;

ClipByChildren :: 0;
IncludeInferiors :: 1;

Unsorted :: 0;
YSorted :: 1;
YXSorted :: 2;
YXBanded :: 3;

CoordModeOrigin :: 0;
CoordModePrevious :: 1;

Complex :: 0;
Nonconvex :: 1;
Convex :: 2;

ArcChord :: 0;
ArcPieSlice :: 1;

GCFunction :: 1 << 0;
GCPlaneMask :: 1 << 1;
GCForeground :: 1 << 2;
GCBackground :: 1 << 3;
GCLineWidth :: 1 << 4;
GCLineStyle :: 1 << 5;
GCCapStyle :: 1 << 6;
GCJoinStyle :: 1 << 7;
GCFillStyle :: 1 << 8;
GCFillRule :: 1 << 9;
GCTile :: 1 << 10;
GCStipple :: 1 << 11;
GCTileStipXOrigin :: 1 << 12;
GCTileStipYOrigin :: 1 << 13;
GCFont :: 1 << 14;
GCSubwindowMode :: 1 << 15;
GCGraphicsExposures :: 1 << 16;
GCClipXOrigin :: 1 << 17;
GCClipYOrigin :: 1 << 18;
GCClipMask :: 1 << 19;
GCDashOffset :: 1 << 20;
GCDashList :: 1 << 21;
GCArcMode :: 1 << 22;

GCLastBit :: 22;

FontLeftToRight :: 0;
FontRightToLeft :: 1;

FontChange :: 255;

XYBitmap :: 0;
XYPixmap :: 1;
ZPixmap :: 2;

AllocNone :: 0;
AllocAll :: 1;

DoRed :: 1 << 0;
DoGreen :: 1 << 1;
DoBlue :: 1 << 2;

CursorShape :: 0;
TileShape :: 1;
StippleShape :: 2;

AutoRepeatModeOff :: 0;
AutoRepeatModeOn :: 1;
AutoRepeatModeDefault :: 2;

LedModeOff :: 0;
LedModeOn :: 1;

KBKeyClickPercent :: 1 << 0;
KBBellPercent :: 1 << 1;
KBBellPitch :: 1 << 2;
KBBellDuration :: 1 << 3;
KBLed :: 1 << 4;
KBLedMode :: 1 << 5;
KBKey :: 1 << 6;
KBAutoRepeatMode :: 1 << 7;

MappingSuccess :: 0;
MappingBusy :: 1;
MappingFailed :: 2;

MappingModifier :: 0;
MappingKeyboard :: 1;
MappingPointer :: 2;

DontPreferBlanking :: 0;
PreferBlanking :: 1;
DefaultBlanking :: 2;

DisableScreenSaver :: 0;
DisableScreenInterval :: 0;

DontAllowExposures :: 0;
AllowExposures :: 1;
DefaultExposures :: 2;

ScreenSaverReset :: 0;
ScreenSaverActive :: 1;

HostInsert :: 0;
HostDelete :: 1;

EnableAccess :: 1;
DisableAccess :: 0;

StaticGray :: 0;
GrayScale :: 1;
StaticColor :: 2;
PseudoColor :: 3;
TrueColor :: 4;
DirectColor :: 5;

LSBFirst :: 0;
MSBFirst :: 1;

XlibSpecificationRelease :: 6;

NeedFunctionPrototypes :: 1;

NeedVarargsPrototypes :: 1;

NeedNestedPrototypes :: 1;

FUNCPROTO :: 15;

NeedWidePrototypes :: 0;

X_HAVE_UTF8_STRING :: 1;

True :: 1;
False :: 0;

QueuedAlready :: 0;
QueuedAfterReading :: 1;
QueuedAfterFlush :: 2;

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

XIMPreeditArea :: 0x0001;
XIMPreeditCallbacks :: 0x0002;
XIMPreeditPosition :: 0x0004;
XIMPreeditNothing :: 0x0008;
XIMPreeditNone :: 0x0010;
XIMStatusArea :: 0x0100;
XIMStatusCallbacks :: 0x0200;
XIMStatusNothing :: 0x0400;
XIMStatusNone :: 0x0800;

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

XBufferOverflow :: -1;
XLookupNone :: 1;
XLookupChars :: 2;
XLookupKeySym :: 3;
XLookupBoth :: 4;

XIMReverse :: 1;
XIMUnderline :: 1 << 1;
XIMHighlight :: 1 << 2;
XIMPrimary :: 1 << 5;
XIMSecondary :: 1 << 6;
XIMTertiary :: 1 << 7;
XIMVisibleToForward :: 1 << 8;
XIMVisibleToBackword :: 1 << 9;
XIMVisibleToCenter :: 1 << 10;

XIMPreeditUnKnown :: 0;
XIMPreeditEnable :: 1;
XIMPreeditDisable :: 1 << 1;

XIMInitialState :: 1;
XIMPreserveState :: 1 << 1;

XIMStringConversionLeftEdge :: 0x00000001;
XIMStringConversionRightEdge :: 0x00000002;
XIMStringConversionTopEdge :: 0x00000004;
XIMStringConversionBottomEdge :: 0x00000008;
XIMStringConversionConcealed :: 0x00000010;
XIMStringConversionWrapped :: 0x00000020;

XIMStringConversionBuffer :: 0x0001;
XIMStringConversionLine :: 0x0002;
XIMStringConversionWord :: 0x0003;
XIMStringConversionChar :: 0x0004;

XIMStringConversionSubstitution :: 0x0001;
XIMStringConversionRetrieval :: 0x0002;

XIMHotKeyStateON :: 0x0001;
XIMHotKeyStateOFF :: 0x0002;

XK_VoidSymbol :: 0xffffff;

XK_BackSpace :: 0xff08;
XK_Tab :: 0xff09;
XK_Linefeed :: 0xff0a;
XK_Clear :: 0xff0b;
XK_Return :: 0xff0d;
XK_Pause :: 0xff13;
XK_Scroll_Lock :: 0xff14;
XK_Sys_Req :: 0xff15;
XK_Escape :: 0xff1b;
XK_Delete :: 0xffff;

XK_Multi_key :: 0xff20;
XK_Codeinput :: 0xff37;
XK_SingleCandidate :: 0xff3c;
XK_MultipleCandidate :: 0xff3d;
XK_PreviousCandidate :: 0xff3e;

XK_Kanji :: 0xff21;
XK_Muhenkan :: 0xff22;
XK_Henkan_Mode :: 0xff23;
XK_Henkan :: 0xff23;
XK_Romaji :: 0xff24;
XK_Hiragana :: 0xff25;
XK_Katakana :: 0xff26;
XK_Hiragana_Katakana :: 0xff27;
XK_Zenkaku :: 0xff28;
XK_Hankaku :: 0xff29;
XK_Zenkaku_Hankaku :: 0xff2a;
XK_Touroku :: 0xff2b;
XK_Massyo :: 0xff2c;
XK_Kana_Lock :: 0xff2d;
XK_Kana_Shift :: 0xff2e;
XK_Eisu_Shift :: 0xff2f;
XK_Eisu_toggle :: 0xff30;
XK_Kanji_Bangou :: 0xff37;
XK_Zen_Koho :: 0xff3d;
XK_Mae_Koho :: 0xff3e;

XK_Home :: 0xff50;
XK_Left :: 0xff51;
XK_Up :: 0xff52;
XK_Right :: 0xff53;
XK_Down :: 0xff54;
XK_Prior :: 0xff55;
XK_Page_Up :: 0xff55;
XK_Next :: 0xff56;
XK_Page_Down :: 0xff56;
XK_End :: 0xff57;
XK_Begin :: 0xff58;

XK_Select :: 0xff60;
XK_Print :: 0xff61;
XK_Execute :: 0xff62;
XK_Insert :: 0xff63;
XK_Undo :: 0xff65;
XK_Redo :: 0xff66;
XK_Menu :: 0xff67;
XK_Find :: 0xff68;
XK_Cancel :: 0xff69;
XK_Help :: 0xff6a;
XK_Break :: 0xff6b;
XK_Mode_switch :: 0xff7e;
XK_script_switch :: 0xff7e;
XK_Num_Lock :: 0xff7f;

XK_KP_Space :: 0xff80;
XK_KP_Tab :: 0xff89;
XK_KP_Enter :: 0xff8d;
XK_KP_F1 :: 0xff91;
XK_KP_F2 :: 0xff92;
XK_KP_F3 :: 0xff93;
XK_KP_F4 :: 0xff94;
XK_KP_Home :: 0xff95;
XK_KP_Left :: 0xff96;
XK_KP_Up :: 0xff97;
XK_KP_Right :: 0xff98;
XK_KP_Down :: 0xff99;
XK_KP_Prior :: 0xff9a;
XK_KP_Page_Up :: 0xff9a;
XK_KP_Next :: 0xff9b;
XK_KP_Page_Down :: 0xff9b;
XK_KP_End :: 0xff9c;
XK_KP_Begin :: 0xff9d;
XK_KP_Insert :: 0xff9e;
XK_KP_Delete :: 0xff9f;
XK_KP_Equal :: 0xffbd;
XK_KP_Multiply :: 0xffaa;
XK_KP_Add :: 0xffab;
XK_KP_Separator :: 0xffac;
XK_KP_Subtract :: 0xffad;
XK_KP_Decimal :: 0xffae;
XK_KP_Divide :: 0xffaf;

XK_KP_0 :: 0xffb0;
XK_KP_1 :: 0xffb1;
XK_KP_2 :: 0xffb2;
XK_KP_3 :: 0xffb3;
XK_KP_4 :: 0xffb4;
XK_KP_5 :: 0xffb5;
XK_KP_6 :: 0xffb6;
XK_KP_7 :: 0xffb7;
XK_KP_8 :: 0xffb8;
XK_KP_9 :: 0xffb9;

XK_F1 :: 0xffbe;
XK_F2 :: 0xffbf;
XK_F3 :: 0xffc0;
XK_F4 :: 0xffc1;
XK_F5 :: 0xffc2;
XK_F6 :: 0xffc3;
XK_F7 :: 0xffc4;
XK_F8 :: 0xffc5;
XK_F9 :: 0xffc6;
XK_F10 :: 0xffc7;
XK_F11 :: 0xffc8;
XK_L1 :: 0xffc8;
XK_F12 :: 0xffc9;
XK_L2 :: 0xffc9;
XK_F13 :: 0xffca;
XK_L3 :: 0xffca;
XK_F14 :: 0xffcb;
XK_L4 :: 0xffcb;
XK_F15 :: 0xffcc;
XK_L5 :: 0xffcc;
XK_F16 :: 0xffcd;
XK_L6 :: 0xffcd;
XK_F17 :: 0xffce;
XK_L7 :: 0xffce;
XK_F18 :: 0xffcf;
XK_L8 :: 0xffcf;
XK_F19 :: 0xffd0;
XK_L9 :: 0xffd0;
XK_F20 :: 0xffd1;
XK_L10 :: 0xffd1;
XK_F21 :: 0xffd2;
XK_R1 :: 0xffd2;
XK_F22 :: 0xffd3;
XK_R2 :: 0xffd3;
XK_F23 :: 0xffd4;
XK_R3 :: 0xffd4;
XK_F24 :: 0xffd5;
XK_R4 :: 0xffd5;
XK_F25 :: 0xffd6;
XK_R5 :: 0xffd6;
XK_F26 :: 0xffd7;
XK_R6 :: 0xffd7;
XK_F27 :: 0xffd8;
XK_R7 :: 0xffd8;
XK_F28 :: 0xffd9;
XK_R8 :: 0xffd9;
XK_F29 :: 0xffda;
XK_R9 :: 0xffda;
XK_F30 :: 0xffdb;
XK_R10 :: 0xffdb;
XK_F31 :: 0xffdc;
XK_R11 :: 0xffdc;
XK_F32 :: 0xffdd;
XK_R12 :: 0xffdd;
XK_F33 :: 0xffde;
XK_R13 :: 0xffde;
XK_F34 :: 0xffdf;
XK_R14 :: 0xffdf;
XK_F35 :: 0xffe0;
XK_R15 :: 0xffe0;

XK_Shift_L :: 0xffe1;
XK_Shift_R :: 0xffe2;
XK_Control_L :: 0xffe3;
XK_Control_R :: 0xffe4;
XK_Caps_Lock :: 0xffe5;
XK_Shift_Lock :: 0xffe6;

XK_Meta_L :: 0xffe7;
XK_Meta_R :: 0xffe8;
XK_Alt_L :: 0xffe9;
XK_Alt_R :: 0xffea;
XK_Super_L :: 0xffeb;
XK_Super_R :: 0xffec;
XK_Hyper_L :: 0xffed;
XK_Hyper_R :: 0xffee;

XK_ISO_Lock :: 0xfe01;
XK_ISO_Level2_Latch :: 0xfe02;
XK_ISO_Level3_Shift :: 0xfe03;
XK_ISO_Level3_Latch :: 0xfe04;
XK_ISO_Level3_Lock :: 0xfe05;
XK_ISO_Level5_Shift :: 0xfe11;
XK_ISO_Level5_Latch :: 0xfe12;
XK_ISO_Level5_Lock :: 0xfe13;
XK_ISO_Group_Shift :: 0xff7e;
XK_ISO_Group_Latch :: 0xfe06;
XK_ISO_Group_Lock :: 0xfe07;
XK_ISO_Next_Group :: 0xfe08;
XK_ISO_Next_Group_Lock :: 0xfe09;
XK_ISO_Prev_Group :: 0xfe0a;
XK_ISO_Prev_Group_Lock :: 0xfe0b;
XK_ISO_First_Group :: 0xfe0c;
XK_ISO_First_Group_Lock :: 0xfe0d;
XK_ISO_Last_Group :: 0xfe0e;
XK_ISO_Last_Group_Lock :: 0xfe0f;

XK_ISO_Left_Tab :: 0xfe20;
XK_ISO_Move_Line_Up :: 0xfe21;
XK_ISO_Move_Line_Down :: 0xfe22;
XK_ISO_Partial_Line_Up :: 0xfe23;
XK_ISO_Partial_Line_Down :: 0xfe24;
XK_ISO_Partial_Space_Left :: 0xfe25;
XK_ISO_Partial_Space_Right :: 0xfe26;
XK_ISO_Set_Margin_Left :: 0xfe27;
XK_ISO_Set_Margin_Right :: 0xfe28;
XK_ISO_Release_Margin_Left :: 0xfe29;
XK_ISO_Release_Margin_Right :: 0xfe2a;
XK_ISO_Release_Both_Margins :: 0xfe2b;
XK_ISO_Fast_Cursor_Left :: 0xfe2c;
XK_ISO_Fast_Cursor_Right :: 0xfe2d;
XK_ISO_Fast_Cursor_Up :: 0xfe2e;
XK_ISO_Fast_Cursor_Down :: 0xfe2f;
XK_ISO_Continuous_Underline :: 0xfe30;
XK_ISO_Discontinuous_Underline :: 0xfe31;
XK_ISO_Emphasize :: 0xfe32;
XK_ISO_Center_Object :: 0xfe33;
XK_ISO_Enter :: 0xfe34;

XK_dead_grave :: 0xfe50;
XK_dead_acute :: 0xfe51;
XK_dead_circumflex :: 0xfe52;
XK_dead_tilde :: 0xfe53;
XK_dead_perispomeni :: 0xfe53;
XK_dead_macron :: 0xfe54;
XK_dead_breve :: 0xfe55;
XK_dead_abovedot :: 0xfe56;
XK_dead_diaeresis :: 0xfe57;
XK_dead_abovering :: 0xfe58;
XK_dead_doubleacute :: 0xfe59;
XK_dead_caron :: 0xfe5a;
XK_dead_cedilla :: 0xfe5b;
XK_dead_ogonek :: 0xfe5c;
XK_dead_iota :: 0xfe5d;
XK_dead_voiced_sound :: 0xfe5e;
XK_dead_semivoiced_sound :: 0xfe5f;
XK_dead_belowdot :: 0xfe60;
XK_dead_hook :: 0xfe61;
XK_dead_horn :: 0xfe62;
XK_dead_stroke :: 0xfe63;
XK_dead_abovecomma :: 0xfe64;
XK_dead_psili :: 0xfe64;
XK_dead_abovereversedcomma :: 0xfe65;
XK_dead_dasia :: 0xfe65;
XK_dead_doublegrave :: 0xfe66;
XK_dead_belowring :: 0xfe67;
XK_dead_belowmacron :: 0xfe68;
XK_dead_belowcircumflex :: 0xfe69;
XK_dead_belowtilde :: 0xfe6a;
XK_dead_belowbreve :: 0xfe6b;
XK_dead_belowdiaeresis :: 0xfe6c;
XK_dead_invertedbreve :: 0xfe6d;
XK_dead_belowcomma :: 0xfe6e;
XK_dead_currency :: 0xfe6f;

XK_dead_lowline :: 0xfe90;
XK_dead_aboveverticalline :: 0xfe91;
XK_dead_belowverticalline :: 0xfe92;
XK_dead_longsolidusoverlay :: 0xfe93;

XK_dead_a :: 0xfe80;
XK_dead_A :: 0xfe81;
XK_dead_e :: 0xfe82;
XK_dead_E :: 0xfe83;
XK_dead_i :: 0xfe84;
XK_dead_I :: 0xfe85;
XK_dead_o :: 0xfe86;
XK_dead_O :: 0xfe87;
XK_dead_u :: 0xfe88;
XK_dead_U :: 0xfe89;
XK_dead_small_schwa :: 0xfe8a;
XK_dead_schwa :: 0xfe8a;
XK_dead_capital_schwa :: 0xfe8b;
XK_dead_SCHWA :: 0xfe8b;

XK_dead_greek :: 0xfe8c;
XK_dead_hamza :: 0xfe8d;

XK_First_Virtual_Screen :: 0xfed0;
XK_Prev_Virtual_Screen :: 0xfed1;
XK_Next_Virtual_Screen :: 0xfed2;
XK_Last_Virtual_Screen :: 0xfed4;
XK_Terminate_Server :: 0xfed5;

XK_AccessX_Enable :: 0xfe70;
XK_AccessX_Feedback_Enable :: 0xfe71;
XK_RepeatKeys_Enable :: 0xfe72;
XK_SlowKeys_Enable :: 0xfe73;
XK_BounceKeys_Enable :: 0xfe74;
XK_StickyKeys_Enable :: 0xfe75;
XK_MouseKeys_Enable :: 0xfe76;
XK_MouseKeys_Accel_Enable :: 0xfe77;
XK_Overlay1_Enable :: 0xfe78;
XK_Overlay2_Enable :: 0xfe79;
XK_AudibleBell_Enable :: 0xfe7a;

XK_Pointer_Left :: 0xfee0;
XK_Pointer_Right :: 0xfee1;
XK_Pointer_Up :: 0xfee2;
XK_Pointer_Down :: 0xfee3;
XK_Pointer_UpLeft :: 0xfee4;
XK_Pointer_UpRight :: 0xfee5;
XK_Pointer_DownLeft :: 0xfee6;
XK_Pointer_DownRight :: 0xfee7;
XK_Pointer_Button_Dflt :: 0xfee8;
XK_Pointer_Button1 :: 0xfee9;
XK_Pointer_Button2 :: 0xfeea;
XK_Pointer_Button3 :: 0xfeeb;
XK_Pointer_Button4 :: 0xfeec;
XK_Pointer_Button5 :: 0xfeed;
XK_Pointer_DblClick_Dflt :: 0xfeee;
XK_Pointer_DblClick1 :: 0xfeef;
XK_Pointer_DblClick2 :: 0xfef0;
XK_Pointer_DblClick3 :: 0xfef1;
XK_Pointer_DblClick4 :: 0xfef2;
XK_Pointer_DblClick5 :: 0xfef3;
XK_Pointer_Drag_Dflt :: 0xfef4;
XK_Pointer_Drag1 :: 0xfef5;
XK_Pointer_Drag2 :: 0xfef6;
XK_Pointer_Drag3 :: 0xfef7;
XK_Pointer_Drag4 :: 0xfef8;
XK_Pointer_Drag5 :: 0xfefd;

XK_Pointer_EnableKeys :: 0xfef9;
XK_Pointer_Accelerate :: 0xfefa;
XK_Pointer_DfltBtnNext :: 0xfefb;
XK_Pointer_DfltBtnPrev :: 0xfefc;

XK_ch :: 0xfea0;
XK_Ch :: 0xfea1;
XK_CH :: 0xfea2;
XK_c_h :: 0xfea3;
XK_C_h :: 0xfea4;
XK_C_H :: 0xfea5;

XK_space :: 0x0020;
XK_exclam :: 0x0021;
XK_quotedbl :: 0x0022;
XK_numbersign :: 0x0023;
XK_dollar :: 0x0024;
XK_percent :: 0x0025;
XK_ampersand :: 0x0026;
XK_apostrophe :: 0x0027;
XK_quoteright :: 0x0027;
XK_parenleft :: 0x0028;
XK_parenright :: 0x0029;
XK_asterisk :: 0x002a;
XK_plus :: 0x002b;
XK_comma :: 0x002c;
XK_minus :: 0x002d;
XK_period :: 0x002e;
XK_slash :: 0x002f;
XK_0 :: 0x0030;
XK_1 :: 0x0031;
XK_2 :: 0x0032;
XK_3 :: 0x0033;
XK_4 :: 0x0034;
XK_5 :: 0x0035;
XK_6 :: 0x0036;
XK_7 :: 0x0037;
XK_8 :: 0x0038;
XK_9 :: 0x0039;
XK_colon :: 0x003a;
XK_semicolon :: 0x003b;
XK_less :: 0x003c;
XK_equal :: 0x003d;
XK_greater :: 0x003e;
XK_question :: 0x003f;
XK_at :: 0x0040;
XK_A :: 0x0041;
XK_B :: 0x0042;
XK_C :: 0x0043;
XK_D :: 0x0044;
XK_E :: 0x0045;
XK_F :: 0x0046;
XK_G :: 0x0047;
XK_H :: 0x0048;
XK_I :: 0x0049;
XK_J :: 0x004a;
XK_K :: 0x004b;
XK_L :: 0x004c;
XK_M :: 0x004d;
XK_N :: 0x004e;
XK_O :: 0x004f;
XK_P :: 0x0050;
XK_Q :: 0x0051;
XK_R :: 0x0052;
XK_S :: 0x0053;
XK_T :: 0x0054;
XK_U :: 0x0055;
XK_V :: 0x0056;
XK_W :: 0x0057;
XK_X :: 0x0058;
XK_Y :: 0x0059;
XK_Z :: 0x005a;
XK_bracketleft :: 0x005b;
XK_backslash :: 0x005c;
XK_bracketright :: 0x005d;
XK_asciicircum :: 0x005e;
XK_underscore :: 0x005f;
XK_grave :: 0x0060;
XK_quoteleft :: 0x0060;
XK_a :: 0x0061;
XK_b :: 0x0062;
XK_c :: 0x0063;
XK_d :: 0x0064;
XK_e :: 0x0065;
XK_f :: 0x0066;
XK_g :: 0x0067;
XK_h :: 0x0068;
XK_i :: 0x0069;
XK_j :: 0x006a;
XK_k :: 0x006b;
XK_l :: 0x006c;
XK_m :: 0x006d;
XK_n :: 0x006e;
XK_o :: 0x006f;
XK_p :: 0x0070;
XK_q :: 0x0071;
XK_r :: 0x0072;
XK_s :: 0x0073;
XK_t :: 0x0074;
XK_u :: 0x0075;
XK_v :: 0x0076;
XK_w :: 0x0077;
XK_x :: 0x0078;
XK_y :: 0x0079;
XK_z :: 0x007a;
XK_braceleft :: 0x007b;
XK_bar :: 0x007c;
XK_braceright :: 0x007d;
XK_asciitilde :: 0x007e;

XK_nobreakspace :: 0x00a0;
XK_exclamdown :: 0x00a1;
XK_cent :: 0x00a2;
XK_sterling :: 0x00a3;
XK_currency :: 0x00a4;
XK_yen :: 0x00a5;
XK_brokenbar :: 0x00a6;
XK_section :: 0x00a7;
XK_diaeresis :: 0x00a8;
XK_copyright :: 0x00a9;
XK_ordfeminine :: 0x00aa;
XK_guillemotleft :: 0x00ab;
XK_guillemetleft :: 0x00ab;
XK_notsign :: 0x00ac;
XK_hyphen :: 0x00ad;
XK_registered :: 0x00ae;
XK_macron :: 0x00af;
XK_degree :: 0x00b0;
XK_plusminus :: 0x00b1;
XK_twosuperior :: 0x00b2;
XK_threesuperior :: 0x00b3;
XK_acute :: 0x00b4;
XK_mu :: 0x00b5;
XK_paragraph :: 0x00b6;
XK_periodcentered :: 0x00b7;
XK_cedilla :: 0x00b8;
XK_onesuperior :: 0x00b9;
XK_masculine :: 0x00ba;
XK_ordmasculine :: 0x00ba;
XK_guillemotright :: 0x00bb;
XK_guillemetright :: 0x00bb;
XK_onequarter :: 0x00bc;
XK_onehalf :: 0x00bd;
XK_threequarters :: 0x00be;
XK_questiondown :: 0x00bf;
XK_Agrave :: 0x00c0;
XK_Aacute :: 0x00c1;
XK_Acircumflex :: 0x00c2;
XK_Atilde :: 0x00c3;
XK_Adiaeresis :: 0x00c4;
XK_Aring :: 0x00c5;
XK_AE :: 0x00c6;
XK_Ccedilla :: 0x00c7;
XK_Egrave :: 0x00c8;
XK_Eacute :: 0x00c9;
XK_Ecircumflex :: 0x00ca;
XK_Ediaeresis :: 0x00cb;
XK_Igrave :: 0x00cc;
XK_Iacute :: 0x00cd;
XK_Icircumflex :: 0x00ce;
XK_Idiaeresis :: 0x00cf;
XK_ETH :: 0x00d0;
XK_Eth :: 0x00d0;
XK_Ntilde :: 0x00d1;
XK_Ograve :: 0x00d2;
XK_Oacute :: 0x00d3;
XK_Ocircumflex :: 0x00d4;
XK_Otilde :: 0x00d5;
XK_Odiaeresis :: 0x00d6;
XK_multiply :: 0x00d7;
XK_Oslash :: 0x00d8;
XK_Ooblique :: 0x00d8;
XK_Ugrave :: 0x00d9;
XK_Uacute :: 0x00da;
XK_Ucircumflex :: 0x00db;
XK_Udiaeresis :: 0x00dc;
XK_Yacute :: 0x00dd;
XK_THORN :: 0x00de;
XK_Thorn :: 0x00de;
XK_ssharp :: 0x00df;
XK_agrave :: 0x00e0;
XK_aacute :: 0x00e1;
XK_acircumflex :: 0x00e2;
XK_atilde :: 0x00e3;
XK_adiaeresis :: 0x00e4;
XK_aring :: 0x00e5;
XK_ae :: 0x00e6;
XK_ccedilla :: 0x00e7;
XK_egrave :: 0x00e8;
XK_eacute :: 0x00e9;
XK_ecircumflex :: 0x00ea;
XK_ediaeresis :: 0x00eb;
XK_igrave :: 0x00ec;
XK_iacute :: 0x00ed;
XK_icircumflex :: 0x00ee;
XK_idiaeresis :: 0x00ef;
XK_eth :: 0x00f0;
XK_ntilde :: 0x00f1;
XK_ograve :: 0x00f2;
XK_oacute :: 0x00f3;
XK_ocircumflex :: 0x00f4;
XK_otilde :: 0x00f5;
XK_odiaeresis :: 0x00f6;
XK_division :: 0x00f7;
XK_oslash :: 0x00f8;
XK_ooblique :: 0x00f8;
XK_ugrave :: 0x00f9;
XK_uacute :: 0x00fa;
XK_ucircumflex :: 0x00fb;
XK_udiaeresis :: 0x00fc;
XK_yacute :: 0x00fd;
XK_thorn :: 0x00fe;
XK_ydiaeresis :: 0x00ff;

XK_Aogonek :: 0x01a1;
XK_breve :: 0x01a2;
XK_Lstroke :: 0x01a3;
XK_Lcaron :: 0x01a5;
XK_Sacute :: 0x01a6;
XK_Scaron :: 0x01a9;
XK_Scedilla :: 0x01aa;
XK_Tcaron :: 0x01ab;
XK_Zacute :: 0x01ac;
XK_Zcaron :: 0x01ae;
XK_Zabovedot :: 0x01af;
XK_aogonek :: 0x01b1;
XK_ogonek :: 0x01b2;
XK_lstroke :: 0x01b3;
XK_lcaron :: 0x01b5;
XK_sacute :: 0x01b6;
XK_caron :: 0x01b7;
XK_scaron :: 0x01b9;
XK_scedilla :: 0x01ba;
XK_tcaron :: 0x01bb;
XK_zacute :: 0x01bc;
XK_doubleacute :: 0x01bd;
XK_zcaron :: 0x01be;
XK_zabovedot :: 0x01bf;
XK_Racute :: 0x01c0;
XK_Abreve :: 0x01c3;
XK_Lacute :: 0x01c5;
XK_Cacute :: 0x01c6;
XK_Ccaron :: 0x01c8;
XK_Eogonek :: 0x01ca;
XK_Ecaron :: 0x01cc;
XK_Dcaron :: 0x01cf;
XK_Dstroke :: 0x01d0;
XK_Nacute :: 0x01d1;
XK_Ncaron :: 0x01d2;
XK_Odoubleacute :: 0x01d5;
XK_Rcaron :: 0x01d8;
XK_Uring :: 0x01d9;
XK_Udoubleacute :: 0x01db;
XK_Tcedilla :: 0x01de;
XK_racute :: 0x01e0;
XK_abreve :: 0x01e3;
XK_lacute :: 0x01e5;
XK_cacute :: 0x01e6;
XK_ccaron :: 0x01e8;
XK_eogonek :: 0x01ea;
XK_ecaron :: 0x01ec;
XK_dcaron :: 0x01ef;
XK_dstroke :: 0x01f0;
XK_nacute :: 0x01f1;
XK_ncaron :: 0x01f2;
XK_odoubleacute :: 0x01f5;
XK_rcaron :: 0x01f8;
XK_uring :: 0x01f9;
XK_udoubleacute :: 0x01fb;
XK_tcedilla :: 0x01fe;
XK_abovedot :: 0x01ff;

XK_Hstroke :: 0x02a1;
XK_Hcircumflex :: 0x02a6;
XK_Iabovedot :: 0x02a9;
XK_Gbreve :: 0x02ab;
XK_Jcircumflex :: 0x02ac;
XK_hstroke :: 0x02b1;
XK_hcircumflex :: 0x02b6;
XK_idotless :: 0x02b9;
XK_gbreve :: 0x02bb;
XK_jcircumflex :: 0x02bc;
XK_Cabovedot :: 0x02c5;
XK_Ccircumflex :: 0x02c6;
XK_Gabovedot :: 0x02d5;
XK_Gcircumflex :: 0x02d8;
XK_Ubreve :: 0x02dd;
XK_Scircumflex :: 0x02de;
XK_cabovedot :: 0x02e5;
XK_ccircumflex :: 0x02e6;
XK_gabovedot :: 0x02f5;
XK_gcircumflex :: 0x02f8;
XK_ubreve :: 0x02fd;
XK_scircumflex :: 0x02fe;

XK_kra :: 0x03a2;
XK_kappa :: 0x03a2;
XK_Rcedilla :: 0x03a3;
XK_Itilde :: 0x03a5;
XK_Lcedilla :: 0x03a6;
XK_Emacron :: 0x03aa;
XK_Gcedilla :: 0x03ab;
XK_Tslash :: 0x03ac;
XK_rcedilla :: 0x03b3;
XK_itilde :: 0x03b5;
XK_lcedilla :: 0x03b6;
XK_emacron :: 0x03ba;
XK_gcedilla :: 0x03bb;
XK_tslash :: 0x03bc;
XK_ENG :: 0x03bd;
XK_eng :: 0x03bf;
XK_Amacron :: 0x03c0;
XK_Iogonek :: 0x03c7;
XK_Eabovedot :: 0x03cc;
XK_Imacron :: 0x03cf;
XK_Ncedilla :: 0x03d1;
XK_Omacron :: 0x03d2;
XK_Kcedilla :: 0x03d3;
XK_Uogonek :: 0x03d9;
XK_Utilde :: 0x03dd;
XK_Umacron :: 0x03de;
XK_amacron :: 0x03e0;
XK_iogonek :: 0x03e7;
XK_eabovedot :: 0x03ec;
XK_imacron :: 0x03ef;
XK_ncedilla :: 0x03f1;
XK_omacron :: 0x03f2;
XK_kcedilla :: 0x03f3;
XK_uogonek :: 0x03f9;
XK_utilde :: 0x03fd;
XK_umacron :: 0x03fe;

XK_Wcircumflex :: 0x1000174;
XK_wcircumflex :: 0x1000175;
XK_Ycircumflex :: 0x1000176;
XK_ycircumflex :: 0x1000177;
XK_Babovedot :: 0x1001e02;
XK_babovedot :: 0x1001e03;
XK_Dabovedot :: 0x1001e0a;
XK_dabovedot :: 0x1001e0b;
XK_Fabovedot :: 0x1001e1e;
XK_fabovedot :: 0x1001e1f;
XK_Mabovedot :: 0x1001e40;
XK_mabovedot :: 0x1001e41;
XK_Pabovedot :: 0x1001e56;
XK_pabovedot :: 0x1001e57;
XK_Sabovedot :: 0x1001e60;
XK_sabovedot :: 0x1001e61;
XK_Tabovedot :: 0x1001e6a;
XK_tabovedot :: 0x1001e6b;
XK_Wgrave :: 0x1001e80;
XK_wgrave :: 0x1001e81;
XK_Wacute :: 0x1001e82;
XK_wacute :: 0x1001e83;
XK_Wdiaeresis :: 0x1001e84;
XK_wdiaeresis :: 0x1001e85;
XK_Ygrave :: 0x1001ef2;
XK_ygrave :: 0x1001ef3;

XK_OE :: 0x13bc;
XK_oe :: 0x13bd;
XK_Ydiaeresis :: 0x13be;

XK_overline :: 0x047e;
XK_kana_fullstop :: 0x04a1;
XK_kana_openingbracket :: 0x04a2;
XK_kana_closingbracket :: 0x04a3;
XK_kana_comma :: 0x04a4;
XK_kana_conjunctive :: 0x04a5;
XK_kana_middledot :: 0x04a5;
XK_kana_WO :: 0x04a6;
XK_kana_a :: 0x04a7;
XK_kana_i :: 0x04a8;
XK_kana_u :: 0x04a9;
XK_kana_e :: 0x04aa;
XK_kana_o :: 0x04ab;
XK_kana_ya :: 0x04ac;
XK_kana_yu :: 0x04ad;
XK_kana_yo :: 0x04ae;
XK_kana_tsu :: 0x04af;
XK_kana_tu :: 0x04af;
XK_prolongedsound :: 0x04b0;
XK_kana_A :: 0x04b1;
XK_kana_I :: 0x04b2;
XK_kana_U :: 0x04b3;
XK_kana_E :: 0x04b4;
XK_kana_O :: 0x04b5;
XK_kana_KA :: 0x04b6;
XK_kana_KI :: 0x04b7;
XK_kana_KU :: 0x04b8;
XK_kana_KE :: 0x04b9;
XK_kana_KO :: 0x04ba;
XK_kana_SA :: 0x04bb;
XK_kana_SHI :: 0x04bc;
XK_kana_SU :: 0x04bd;
XK_kana_SE :: 0x04be;
XK_kana_SO :: 0x04bf;
XK_kana_TA :: 0x04c0;
XK_kana_CHI :: 0x04c1;
XK_kana_TI :: 0x04c1;
XK_kana_TSU :: 0x04c2;
XK_kana_TU :: 0x04c2;
XK_kana_TE :: 0x04c3;
XK_kana_TO :: 0x04c4;
XK_kana_NA :: 0x04c5;
XK_kana_NI :: 0x04c6;
XK_kana_NU :: 0x04c7;
XK_kana_NE :: 0x04c8;
XK_kana_NO :: 0x04c9;
XK_kana_HA :: 0x04ca;
XK_kana_HI :: 0x04cb;
XK_kana_FU :: 0x04cc;
XK_kana_HU :: 0x04cc;
XK_kana_HE :: 0x04cd;
XK_kana_HO :: 0x04ce;
XK_kana_MA :: 0x04cf;
XK_kana_MI :: 0x04d0;
XK_kana_MU :: 0x04d1;
XK_kana_ME :: 0x04d2;
XK_kana_MO :: 0x04d3;
XK_kana_YA :: 0x04d4;
XK_kana_YU :: 0x04d5;
XK_kana_YO :: 0x04d6;
XK_kana_RA :: 0x04d7;
XK_kana_RI :: 0x04d8;
XK_kana_RU :: 0x04d9;
XK_kana_RE :: 0x04da;
XK_kana_RO :: 0x04db;
XK_kana_WA :: 0x04dc;
XK_kana_N :: 0x04dd;
XK_voicedsound :: 0x04de;
XK_semivoicedsound :: 0x04df;
XK_kana_switch :: 0xff7e;

XK_Farsi_0 :: 0x10006f0;
XK_Farsi_1 :: 0x10006f1;
XK_Farsi_2 :: 0x10006f2;
XK_Farsi_3 :: 0x10006f3;
XK_Farsi_4 :: 0x10006f4;
XK_Farsi_5 :: 0x10006f5;
XK_Farsi_6 :: 0x10006f6;
XK_Farsi_7 :: 0x10006f7;
XK_Farsi_8 :: 0x10006f8;
XK_Farsi_9 :: 0x10006f9;
XK_Arabic_percent :: 0x100066a;
XK_Arabic_superscript_alef :: 0x1000670;
XK_Arabic_tteh :: 0x1000679;
XK_Arabic_peh :: 0x100067e;
XK_Arabic_tcheh :: 0x1000686;
XK_Arabic_ddal :: 0x1000688;
XK_Arabic_rreh :: 0x1000691;
XK_Arabic_comma :: 0x05ac;
XK_Arabic_fullstop :: 0x10006d4;
XK_Arabic_0 :: 0x1000660;
XK_Arabic_1 :: 0x1000661;
XK_Arabic_2 :: 0x1000662;
XK_Arabic_3 :: 0x1000663;
XK_Arabic_4 :: 0x1000664;
XK_Arabic_5 :: 0x1000665;
XK_Arabic_6 :: 0x1000666;
XK_Arabic_7 :: 0x1000667;
XK_Arabic_8 :: 0x1000668;
XK_Arabic_9 :: 0x1000669;
XK_Arabic_semicolon :: 0x05bb;
XK_Arabic_question_mark :: 0x05bf;
XK_Arabic_hamza :: 0x05c1;
XK_Arabic_maddaonalef :: 0x05c2;
XK_Arabic_hamzaonalef :: 0x05c3;
XK_Arabic_hamzaonwaw :: 0x05c4;
XK_Arabic_hamzaunderalef :: 0x05c5;
XK_Arabic_hamzaonyeh :: 0x05c6;
XK_Arabic_alef :: 0x05c7;
XK_Arabic_beh :: 0x05c8;
XK_Arabic_tehmarbuta :: 0x05c9;
XK_Arabic_teh :: 0x05ca;
XK_Arabic_theh :: 0x05cb;
XK_Arabic_jeem :: 0x05cc;
XK_Arabic_hah :: 0x05cd;
XK_Arabic_khah :: 0x05ce;
XK_Arabic_dal :: 0x05cf;
XK_Arabic_thal :: 0x05d0;
XK_Arabic_ra :: 0x05d1;
XK_Arabic_zain :: 0x05d2;
XK_Arabic_seen :: 0x05d3;
XK_Arabic_sheen :: 0x05d4;
XK_Arabic_sad :: 0x05d5;
XK_Arabic_dad :: 0x05d6;
XK_Arabic_tah :: 0x05d7;
XK_Arabic_zah :: 0x05d8;
XK_Arabic_ain :: 0x05d9;
XK_Arabic_ghain :: 0x05da;
XK_Arabic_tatweel :: 0x05e0;
XK_Arabic_feh :: 0x05e1;
XK_Arabic_qaf :: 0x05e2;
XK_Arabic_kaf :: 0x05e3;
XK_Arabic_lam :: 0x05e4;
XK_Arabic_meem :: 0x05e5;
XK_Arabic_noon :: 0x05e6;
XK_Arabic_ha :: 0x05e7;
XK_Arabic_heh :: 0x05e7;
XK_Arabic_waw :: 0x05e8;
XK_Arabic_alefmaksura :: 0x05e9;
XK_Arabic_yeh :: 0x05ea;
XK_Arabic_fathatan :: 0x05eb;
XK_Arabic_dammatan :: 0x05ec;
XK_Arabic_kasratan :: 0x05ed;
XK_Arabic_fatha :: 0x05ee;
XK_Arabic_damma :: 0x05ef;
XK_Arabic_kasra :: 0x05f0;
XK_Arabic_shadda :: 0x05f1;
XK_Arabic_sukun :: 0x05f2;
XK_Arabic_madda_above :: 0x1000653;
XK_Arabic_hamza_above :: 0x1000654;
XK_Arabic_hamza_below :: 0x1000655;
XK_Arabic_jeh :: 0x1000698;
XK_Arabic_veh :: 0x10006a4;
XK_Arabic_keheh :: 0x10006a9;
XK_Arabic_gaf :: 0x10006af;
XK_Arabic_noon_ghunna :: 0x10006ba;
XK_Arabic_heh_doachashmee :: 0x10006be;
XK_Farsi_yeh :: 0x10006cc;
XK_Arabic_farsi_yeh :: 0x10006cc;
XK_Arabic_yeh_baree :: 0x10006d2;
XK_Arabic_heh_goal :: 0x10006c1;
XK_Arabic_switch :: 0xff7e;

XK_Cyrillic_GHE_bar :: 0x1000492;
XK_Cyrillic_ghe_bar :: 0x1000493;
XK_Cyrillic_ZHE_descender :: 0x1000496;
XK_Cyrillic_zhe_descender :: 0x1000497;
XK_Cyrillic_KA_descender :: 0x100049a;
XK_Cyrillic_ka_descender :: 0x100049b;
XK_Cyrillic_KA_vertstroke :: 0x100049c;
XK_Cyrillic_ka_vertstroke :: 0x100049d;
XK_Cyrillic_EN_descender :: 0x10004a2;
XK_Cyrillic_en_descender :: 0x10004a3;
XK_Cyrillic_U_straight :: 0x10004ae;
XK_Cyrillic_u_straight :: 0x10004af;
XK_Cyrillic_U_straight_bar :: 0x10004b0;
XK_Cyrillic_u_straight_bar :: 0x10004b1;
XK_Cyrillic_HA_descender :: 0x10004b2;
XK_Cyrillic_ha_descender :: 0x10004b3;
XK_Cyrillic_CHE_descender :: 0x10004b6;
XK_Cyrillic_che_descender :: 0x10004b7;
XK_Cyrillic_CHE_vertstroke :: 0x10004b8;
XK_Cyrillic_che_vertstroke :: 0x10004b9;
XK_Cyrillic_SHHA :: 0x10004ba;
XK_Cyrillic_shha :: 0x10004bb;

XK_Cyrillic_SCHWA :: 0x10004d8;
XK_Cyrillic_schwa :: 0x10004d9;
XK_Cyrillic_I_macron :: 0x10004e2;
XK_Cyrillic_i_macron :: 0x10004e3;
XK_Cyrillic_O_bar :: 0x10004e8;
XK_Cyrillic_o_bar :: 0x10004e9;
XK_Cyrillic_U_macron :: 0x10004ee;
XK_Cyrillic_u_macron :: 0x10004ef;

XK_Serbian_dje :: 0x06a1;
XK_Macedonia_gje :: 0x06a2;
XK_Cyrillic_io :: 0x06a3;
XK_Ukrainian_ie :: 0x06a4;
XK_Ukranian_je :: 0x06a4;
XK_Macedonia_dse :: 0x06a5;
XK_Ukrainian_i :: 0x06a6;
XK_Ukranian_i :: 0x06a6;
XK_Ukrainian_yi :: 0x06a7;
XK_Ukranian_yi :: 0x06a7;
XK_Cyrillic_je :: 0x06a8;
XK_Serbian_je :: 0x06a8;
XK_Cyrillic_lje :: 0x06a9;
XK_Serbian_lje :: 0x06a9;
XK_Cyrillic_nje :: 0x06aa;
XK_Serbian_nje :: 0x06aa;
XK_Serbian_tshe :: 0x06ab;
XK_Macedonia_kje :: 0x06ac;
XK_Ukrainian_ghe_with_upturn :: 0x06ad;
XK_Byelorussian_shortu :: 0x06ae;
XK_Cyrillic_dzhe :: 0x06af;
XK_Serbian_dze :: 0x06af;
XK_numerosign :: 0x06b0;
XK_Serbian_DJE :: 0x06b1;
XK_Macedonia_GJE :: 0x06b2;
XK_Cyrillic_IO :: 0x06b3;
XK_Ukrainian_IE :: 0x06b4;
XK_Ukranian_JE :: 0x06b4;
XK_Macedonia_DSE :: 0x06b5;
XK_Ukrainian_I :: 0x06b6;
XK_Ukranian_I :: 0x06b6;
XK_Ukrainian_YI :: 0x06b7;
XK_Ukranian_YI :: 0x06b7;
XK_Cyrillic_JE :: 0x06b8;
XK_Serbian_JE :: 0x06b8;
XK_Cyrillic_LJE :: 0x06b9;
XK_Serbian_LJE :: 0x06b9;
XK_Cyrillic_NJE :: 0x06ba;
XK_Serbian_NJE :: 0x06ba;
XK_Serbian_TSHE :: 0x06bb;
XK_Macedonia_KJE :: 0x06bc;
XK_Ukrainian_GHE_WITH_UPTURN :: 0x06bd;
XK_Byelorussian_SHORTU :: 0x06be;
XK_Cyrillic_DZHE :: 0x06bf;
XK_Serbian_DZE :: 0x06bf;
XK_Cyrillic_yu :: 0x06c0;
XK_Cyrillic_a :: 0x06c1;
XK_Cyrillic_be :: 0x06c2;
XK_Cyrillic_tse :: 0x06c3;
XK_Cyrillic_de :: 0x06c4;
XK_Cyrillic_ie :: 0x06c5;
XK_Cyrillic_ef :: 0x06c6;
XK_Cyrillic_ghe :: 0x06c7;
XK_Cyrillic_ha :: 0x06c8;
XK_Cyrillic_i :: 0x06c9;
XK_Cyrillic_shorti :: 0x06ca;
XK_Cyrillic_ka :: 0x06cb;
XK_Cyrillic_el :: 0x06cc;
XK_Cyrillic_em :: 0x06cd;
XK_Cyrillic_en :: 0x06ce;
XK_Cyrillic_o :: 0x06cf;
XK_Cyrillic_pe :: 0x06d0;
XK_Cyrillic_ya :: 0x06d1;
XK_Cyrillic_er :: 0x06d2;
XK_Cyrillic_es :: 0x06d3;
XK_Cyrillic_te :: 0x06d4;
XK_Cyrillic_u :: 0x06d5;
XK_Cyrillic_zhe :: 0x06d6;
XK_Cyrillic_ve :: 0x06d7;
XK_Cyrillic_softsign :: 0x06d8;
XK_Cyrillic_yeru :: 0x06d9;
XK_Cyrillic_ze :: 0x06da;
XK_Cyrillic_sha :: 0x06db;
XK_Cyrillic_e :: 0x06dc;
XK_Cyrillic_shcha :: 0x06dd;
XK_Cyrillic_che :: 0x06de;
XK_Cyrillic_hardsign :: 0x06df;
XK_Cyrillic_YU :: 0x06e0;
XK_Cyrillic_A :: 0x06e1;
XK_Cyrillic_BE :: 0x06e2;
XK_Cyrillic_TSE :: 0x06e3;
XK_Cyrillic_DE :: 0x06e4;
XK_Cyrillic_IE :: 0x06e5;
XK_Cyrillic_EF :: 0x06e6;
XK_Cyrillic_GHE :: 0x06e7;
XK_Cyrillic_HA :: 0x06e8;
XK_Cyrillic_I :: 0x06e9;
XK_Cyrillic_SHORTI :: 0x06ea;
XK_Cyrillic_KA :: 0x06eb;
XK_Cyrillic_EL :: 0x06ec;
XK_Cyrillic_EM :: 0x06ed;
XK_Cyrillic_EN :: 0x06ee;
XK_Cyrillic_O :: 0x06ef;
XK_Cyrillic_PE :: 0x06f0;
XK_Cyrillic_YA :: 0x06f1;
XK_Cyrillic_ER :: 0x06f2;
XK_Cyrillic_ES :: 0x06f3;
XK_Cyrillic_TE :: 0x06f4;
XK_Cyrillic_U :: 0x06f5;
XK_Cyrillic_ZHE :: 0x06f6;
XK_Cyrillic_VE :: 0x06f7;
XK_Cyrillic_SOFTSIGN :: 0x06f8;
XK_Cyrillic_YERU :: 0x06f9;
XK_Cyrillic_ZE :: 0x06fa;
XK_Cyrillic_SHA :: 0x06fb;
XK_Cyrillic_E :: 0x06fc;
XK_Cyrillic_SHCHA :: 0x06fd;
XK_Cyrillic_CHE :: 0x06fe;
XK_Cyrillic_HARDSIGN :: 0x06ff;

XK_Greek_ALPHAaccent :: 0x07a1;
XK_Greek_EPSILONaccent :: 0x07a2;
XK_Greek_ETAaccent :: 0x07a3;
XK_Greek_IOTAaccent :: 0x07a4;
XK_Greek_IOTAdieresis :: 0x07a5;
XK_Greek_IOTAdiaeresis :: 0x07a5;
XK_Greek_OMICRONaccent :: 0x07a7;
XK_Greek_UPSILONaccent :: 0x07a8;
XK_Greek_UPSILONdieresis :: 0x07a9;
XK_Greek_OMEGAaccent :: 0x07ab;
XK_Greek_accentdieresis :: 0x07ae;
XK_Greek_horizbar :: 0x07af;
XK_Greek_alphaaccent :: 0x07b1;
XK_Greek_epsilonaccent :: 0x07b2;
XK_Greek_etaaccent :: 0x07b3;
XK_Greek_iotaaccent :: 0x07b4;
XK_Greek_iotadieresis :: 0x07b5;
XK_Greek_iotaaccentdieresis :: 0x07b6;
XK_Greek_omicronaccent :: 0x07b7;
XK_Greek_upsilonaccent :: 0x07b8;
XK_Greek_upsilondieresis :: 0x07b9;
XK_Greek_upsilonaccentdieresis :: 0x07ba;
XK_Greek_omegaaccent :: 0x07bb;
XK_Greek_ALPHA :: 0x07c1;
XK_Greek_BETA :: 0x07c2;
XK_Greek_GAMMA :: 0x07c3;
XK_Greek_DELTA :: 0x07c4;
XK_Greek_EPSILON :: 0x07c5;
XK_Greek_ZETA :: 0x07c6;
XK_Greek_ETA :: 0x07c7;
XK_Greek_THETA :: 0x07c8;
XK_Greek_IOTA :: 0x07c9;
XK_Greek_KAPPA :: 0x07ca;
XK_Greek_LAMDA :: 0x07cb;
XK_Greek_LAMBDA :: 0x07cb;
XK_Greek_MU :: 0x07cc;
XK_Greek_NU :: 0x07cd;
XK_Greek_XI :: 0x07ce;
XK_Greek_OMICRON :: 0x07cf;
XK_Greek_PI :: 0x07d0;
XK_Greek_RHO :: 0x07d1;
XK_Greek_SIGMA :: 0x07d2;
XK_Greek_TAU :: 0x07d4;
XK_Greek_UPSILON :: 0x07d5;
XK_Greek_PHI :: 0x07d6;
XK_Greek_CHI :: 0x07d7;
XK_Greek_PSI :: 0x07d8;
XK_Greek_OMEGA :: 0x07d9;
XK_Greek_alpha :: 0x07e1;
XK_Greek_beta :: 0x07e2;
XK_Greek_gamma :: 0x07e3;
XK_Greek_delta :: 0x07e4;
XK_Greek_epsilon :: 0x07e5;
XK_Greek_zeta :: 0x07e6;
XK_Greek_eta :: 0x07e7;
XK_Greek_theta :: 0x07e8;
XK_Greek_iota :: 0x07e9;
XK_Greek_kappa :: 0x07ea;
XK_Greek_lamda :: 0x07eb;
XK_Greek_lambda :: 0x07eb;
XK_Greek_mu :: 0x07ec;
XK_Greek_nu :: 0x07ed;
XK_Greek_xi :: 0x07ee;
XK_Greek_omicron :: 0x07ef;
XK_Greek_pi :: 0x07f0;
XK_Greek_rho :: 0x07f1;
XK_Greek_sigma :: 0x07f2;
XK_Greek_finalsmallsigma :: 0x07f3;
XK_Greek_tau :: 0x07f4;
XK_Greek_upsilon :: 0x07f5;
XK_Greek_phi :: 0x07f6;
XK_Greek_chi :: 0x07f7;
XK_Greek_psi :: 0x07f8;
XK_Greek_omega :: 0x07f9;
XK_Greek_switch :: 0xff7e;

XK_hebrew_doublelowline :: 0x0cdf;
XK_hebrew_aleph :: 0x0ce0;
XK_hebrew_bet :: 0x0ce1;
XK_hebrew_beth :: 0x0ce1;
XK_hebrew_gimel :: 0x0ce2;
XK_hebrew_gimmel :: 0x0ce2;
XK_hebrew_dalet :: 0x0ce3;
XK_hebrew_daleth :: 0x0ce3;
XK_hebrew_he :: 0x0ce4;
XK_hebrew_waw :: 0x0ce5;
XK_hebrew_zain :: 0x0ce6;
XK_hebrew_zayin :: 0x0ce6;
XK_hebrew_chet :: 0x0ce7;
XK_hebrew_het :: 0x0ce7;
XK_hebrew_tet :: 0x0ce8;
XK_hebrew_teth :: 0x0ce8;
XK_hebrew_yod :: 0x0ce9;
XK_hebrew_finalkaph :: 0x0cea;
XK_hebrew_kaph :: 0x0ceb;
XK_hebrew_lamed :: 0x0cec;
XK_hebrew_finalmem :: 0x0ced;
XK_hebrew_mem :: 0x0cee;
XK_hebrew_finalnun :: 0x0cef;
XK_hebrew_nun :: 0x0cf0;
XK_hebrew_samech :: 0x0cf1;
XK_hebrew_samekh :: 0x0cf1;
XK_hebrew_ayin :: 0x0cf2;
XK_hebrew_finalpe :: 0x0cf3;
XK_hebrew_pe :: 0x0cf4;
XK_hebrew_finalzade :: 0x0cf5;
XK_hebrew_finalzadi :: 0x0cf5;
XK_hebrew_zade :: 0x0cf6;
XK_hebrew_zadi :: 0x0cf6;
XK_hebrew_qoph :: 0x0cf7;
XK_hebrew_kuf :: 0x0cf7;
XK_hebrew_resh :: 0x0cf8;
XK_hebrew_shin :: 0x0cf9;
XK_hebrew_taw :: 0x0cfa;
XK_hebrew_taf :: 0x0cfa;
XK_Hebrew_switch :: 0xff7e;

XK_Thai_kokai :: 0x0da1;
XK_Thai_khokhai :: 0x0da2;
XK_Thai_khokhuat :: 0x0da3;
XK_Thai_khokhwai :: 0x0da4;
XK_Thai_khokhon :: 0x0da5;
XK_Thai_khorakhang :: 0x0da6;
XK_Thai_ngongu :: 0x0da7;
XK_Thai_chochan :: 0x0da8;
XK_Thai_choching :: 0x0da9;
XK_Thai_chochang :: 0x0daa;
XK_Thai_soso :: 0x0dab;
XK_Thai_chochoe :: 0x0dac;
XK_Thai_yoying :: 0x0dad;
XK_Thai_dochada :: 0x0dae;
XK_Thai_topatak :: 0x0daf;
XK_Thai_thothan :: 0x0db0;
XK_Thai_thonangmontho :: 0x0db1;
XK_Thai_thophuthao :: 0x0db2;
XK_Thai_nonen :: 0x0db3;
XK_Thai_dodek :: 0x0db4;
XK_Thai_totao :: 0x0db5;
XK_Thai_thothung :: 0x0db6;
XK_Thai_thothahan :: 0x0db7;
XK_Thai_thothong :: 0x0db8;
XK_Thai_nonu :: 0x0db9;
XK_Thai_bobaimai :: 0x0dba;
XK_Thai_popla :: 0x0dbb;
XK_Thai_phophung :: 0x0dbc;
XK_Thai_fofa :: 0x0dbd;
XK_Thai_phophan :: 0x0dbe;
XK_Thai_fofan :: 0x0dbf;
XK_Thai_phosamphao :: 0x0dc0;
XK_Thai_moma :: 0x0dc1;
XK_Thai_yoyak :: 0x0dc2;
XK_Thai_rorua :: 0x0dc3;
XK_Thai_ru :: 0x0dc4;
XK_Thai_loling :: 0x0dc5;
XK_Thai_lu :: 0x0dc6;
XK_Thai_wowaen :: 0x0dc7;
XK_Thai_sosala :: 0x0dc8;
XK_Thai_sorusi :: 0x0dc9;
XK_Thai_sosua :: 0x0dca;
XK_Thai_hohip :: 0x0dcb;
XK_Thai_lochula :: 0x0dcc;
XK_Thai_oang :: 0x0dcd;
XK_Thai_honokhuk :: 0x0dce;
XK_Thai_paiyannoi :: 0x0dcf;
XK_Thai_saraa :: 0x0dd0;
XK_Thai_maihanakat :: 0x0dd1;
XK_Thai_saraaa :: 0x0dd2;
XK_Thai_saraam :: 0x0dd3;
XK_Thai_sarai :: 0x0dd4;
XK_Thai_saraii :: 0x0dd5;
XK_Thai_saraue :: 0x0dd6;
XK_Thai_sarauee :: 0x0dd7;
XK_Thai_sarau :: 0x0dd8;
XK_Thai_sarauu :: 0x0dd9;
XK_Thai_phinthu :: 0x0dda;
XK_Thai_maihanakat_maitho :: 0x0dde;
XK_Thai_baht :: 0x0ddf;
XK_Thai_sarae :: 0x0de0;
XK_Thai_saraae :: 0x0de1;
XK_Thai_sarao :: 0x0de2;
XK_Thai_saraaimaimuan :: 0x0de3;
XK_Thai_saraaimaimalai :: 0x0de4;
XK_Thai_lakkhangyao :: 0x0de5;
XK_Thai_maiyamok :: 0x0de6;
XK_Thai_maitaikhu :: 0x0de7;
XK_Thai_maiek :: 0x0de8;
XK_Thai_maitho :: 0x0de9;
XK_Thai_maitri :: 0x0dea;
XK_Thai_maichattawa :: 0x0deb;
XK_Thai_thanthakhat :: 0x0dec;
XK_Thai_nikhahit :: 0x0ded;
XK_Thai_leksun :: 0x0df0;
XK_Thai_leknung :: 0x0df1;
XK_Thai_leksong :: 0x0df2;
XK_Thai_leksam :: 0x0df3;
XK_Thai_leksi :: 0x0df4;
XK_Thai_lekha :: 0x0df5;
XK_Thai_lekhok :: 0x0df6;
XK_Thai_lekchet :: 0x0df7;
XK_Thai_lekpaet :: 0x0df8;
XK_Thai_lekkao :: 0x0df9;

XK_Hangul :: 0xff31;
XK_Hangul_Start :: 0xff32;
XK_Hangul_End :: 0xff33;
XK_Hangul_Hanja :: 0xff34;
XK_Hangul_Jamo :: 0xff35;
XK_Hangul_Romaja :: 0xff36;
XK_Hangul_Codeinput :: 0xff37;
XK_Hangul_Jeonja :: 0xff38;
XK_Hangul_Banja :: 0xff39;
XK_Hangul_PreHanja :: 0xff3a;
XK_Hangul_PostHanja :: 0xff3b;
XK_Hangul_SingleCandidate :: 0xff3c;
XK_Hangul_MultipleCandidate :: 0xff3d;
XK_Hangul_PreviousCandidate :: 0xff3e;
XK_Hangul_Special :: 0xff3f;
XK_Hangul_switch :: 0xff7e;

XK_Hangul_Kiyeog :: 0x0ea1;
XK_Hangul_SsangKiyeog :: 0x0ea2;
XK_Hangul_KiyeogSios :: 0x0ea3;
XK_Hangul_Nieun :: 0x0ea4;
XK_Hangul_NieunJieuj :: 0x0ea5;
XK_Hangul_NieunHieuh :: 0x0ea6;
XK_Hangul_Dikeud :: 0x0ea7;
XK_Hangul_SsangDikeud :: 0x0ea8;
XK_Hangul_Rieul :: 0x0ea9;
XK_Hangul_RieulKiyeog :: 0x0eaa;
XK_Hangul_RieulMieum :: 0x0eab;
XK_Hangul_RieulPieub :: 0x0eac;
XK_Hangul_RieulSios :: 0x0ead;
XK_Hangul_RieulTieut :: 0x0eae;
XK_Hangul_RieulPhieuf :: 0x0eaf;
XK_Hangul_RieulHieuh :: 0x0eb0;
XK_Hangul_Mieum :: 0x0eb1;
XK_Hangul_Pieub :: 0x0eb2;
XK_Hangul_SsangPieub :: 0x0eb3;
XK_Hangul_PieubSios :: 0x0eb4;
XK_Hangul_Sios :: 0x0eb5;
XK_Hangul_SsangSios :: 0x0eb6;
XK_Hangul_Ieung :: 0x0eb7;
XK_Hangul_Jieuj :: 0x0eb8;
XK_Hangul_SsangJieuj :: 0x0eb9;
XK_Hangul_Cieuc :: 0x0eba;
XK_Hangul_Khieuq :: 0x0ebb;
XK_Hangul_Tieut :: 0x0ebc;
XK_Hangul_Phieuf :: 0x0ebd;
XK_Hangul_Hieuh :: 0x0ebe;

XK_Hangul_A :: 0x0ebf;
XK_Hangul_AE :: 0x0ec0;
XK_Hangul_YA :: 0x0ec1;
XK_Hangul_YAE :: 0x0ec2;
XK_Hangul_EO :: 0x0ec3;
XK_Hangul_E :: 0x0ec4;
XK_Hangul_YEO :: 0x0ec5;
XK_Hangul_YE :: 0x0ec6;
XK_Hangul_O :: 0x0ec7;
XK_Hangul_WA :: 0x0ec8;
XK_Hangul_WAE :: 0x0ec9;
XK_Hangul_OE :: 0x0eca;
XK_Hangul_YO :: 0x0ecb;
XK_Hangul_U :: 0x0ecc;
XK_Hangul_WEO :: 0x0ecd;
XK_Hangul_WE :: 0x0ece;
XK_Hangul_WI :: 0x0ecf;
XK_Hangul_YU :: 0x0ed0;
XK_Hangul_EU :: 0x0ed1;
XK_Hangul_YI :: 0x0ed2;
XK_Hangul_I :: 0x0ed3;

XK_Hangul_J_Kiyeog :: 0x0ed4;
XK_Hangul_J_SsangKiyeog :: 0x0ed5;
XK_Hangul_J_KiyeogSios :: 0x0ed6;
XK_Hangul_J_Nieun :: 0x0ed7;
XK_Hangul_J_NieunJieuj :: 0x0ed8;
XK_Hangul_J_NieunHieuh :: 0x0ed9;
XK_Hangul_J_Dikeud :: 0x0eda;
XK_Hangul_J_Rieul :: 0x0edb;
XK_Hangul_J_RieulKiyeog :: 0x0edc;
XK_Hangul_J_RieulMieum :: 0x0edd;
XK_Hangul_J_RieulPieub :: 0x0ede;
XK_Hangul_J_RieulSios :: 0x0edf;
XK_Hangul_J_RieulTieut :: 0x0ee0;
XK_Hangul_J_RieulPhieuf :: 0x0ee1;
XK_Hangul_J_RieulHieuh :: 0x0ee2;
XK_Hangul_J_Mieum :: 0x0ee3;
XK_Hangul_J_Pieub :: 0x0ee4;
XK_Hangul_J_PieubSios :: 0x0ee5;
XK_Hangul_J_Sios :: 0x0ee6;
XK_Hangul_J_SsangSios :: 0x0ee7;
XK_Hangul_J_Ieung :: 0x0ee8;
XK_Hangul_J_Jieuj :: 0x0ee9;
XK_Hangul_J_Cieuc :: 0x0eea;
XK_Hangul_J_Khieuq :: 0x0eeb;
XK_Hangul_J_Tieut :: 0x0eec;
XK_Hangul_J_Phieuf :: 0x0eed;
XK_Hangul_J_Hieuh :: 0x0eee;

XK_Hangul_RieulYeorinHieuh :: 0x0eef;
XK_Hangul_SunkyeongeumMieum :: 0x0ef0;
XK_Hangul_SunkyeongeumPieub :: 0x0ef1;
XK_Hangul_PanSios :: 0x0ef2;
XK_Hangul_KkogjiDalrinIeung :: 0x0ef3;
XK_Hangul_SunkyeongeumPhieuf :: 0x0ef4;
XK_Hangul_YeorinHieuh :: 0x0ef5;

XK_Hangul_AraeA :: 0x0ef6;
XK_Hangul_AraeAE :: 0x0ef7;

XK_Hangul_J_PanSios :: 0x0ef8;
XK_Hangul_J_KkogjiDalrinIeung :: 0x0ef9;
XK_Hangul_J_YeorinHieuh :: 0x0efa;

XK_Korean_Won :: 0x0eff;

XK_Armenian_ligature_ew :: 0x1000587;
XK_Armenian_full_stop :: 0x1000589;
XK_Armenian_verjaket :: 0x1000589;
XK_Armenian_separation_mark :: 0x100055d;
XK_Armenian_but :: 0x100055d;
XK_Armenian_hyphen :: 0x100058a;
XK_Armenian_yentamna :: 0x100058a;
XK_Armenian_exclam :: 0x100055c;
XK_Armenian_amanak :: 0x100055c;
XK_Armenian_accent :: 0x100055b;
XK_Armenian_shesht :: 0x100055b;
XK_Armenian_question :: 0x100055e;
XK_Armenian_paruyk :: 0x100055e;
XK_Armenian_AYB :: 0x1000531;
XK_Armenian_ayb :: 0x1000561;
XK_Armenian_BEN :: 0x1000532;
XK_Armenian_ben :: 0x1000562;
XK_Armenian_GIM :: 0x1000533;
XK_Armenian_gim :: 0x1000563;
XK_Armenian_DA :: 0x1000534;
XK_Armenian_da :: 0x1000564;
XK_Armenian_YECH :: 0x1000535;
XK_Armenian_yech :: 0x1000565;
XK_Armenian_ZA :: 0x1000536;
XK_Armenian_za :: 0x1000566;
XK_Armenian_E :: 0x1000537;
XK_Armenian_e :: 0x1000567;
XK_Armenian_AT :: 0x1000538;
XK_Armenian_at :: 0x1000568;
XK_Armenian_TO :: 0x1000539;
XK_Armenian_to :: 0x1000569;
XK_Armenian_ZHE :: 0x100053a;
XK_Armenian_zhe :: 0x100056a;
XK_Armenian_INI :: 0x100053b;
XK_Armenian_ini :: 0x100056b;
XK_Armenian_LYUN :: 0x100053c;
XK_Armenian_lyun :: 0x100056c;
XK_Armenian_KHE :: 0x100053d;
XK_Armenian_khe :: 0x100056d;
XK_Armenian_TSA :: 0x100053e;
XK_Armenian_tsa :: 0x100056e;
XK_Armenian_KEN :: 0x100053f;
XK_Armenian_ken :: 0x100056f;
XK_Armenian_HO :: 0x1000540;
XK_Armenian_ho :: 0x1000570;
XK_Armenian_DZA :: 0x1000541;
XK_Armenian_dza :: 0x1000571;
XK_Armenian_GHAT :: 0x1000542;
XK_Armenian_ghat :: 0x1000572;
XK_Armenian_TCHE :: 0x1000543;
XK_Armenian_tche :: 0x1000573;
XK_Armenian_MEN :: 0x1000544;
XK_Armenian_men :: 0x1000574;
XK_Armenian_HI :: 0x1000545;
XK_Armenian_hi :: 0x1000575;
XK_Armenian_NU :: 0x1000546;
XK_Armenian_nu :: 0x1000576;
XK_Armenian_SHA :: 0x1000547;
XK_Armenian_sha :: 0x1000577;
XK_Armenian_VO :: 0x1000548;
XK_Armenian_vo :: 0x1000578;
XK_Armenian_CHA :: 0x1000549;
XK_Armenian_cha :: 0x1000579;
XK_Armenian_PE :: 0x100054a;
XK_Armenian_pe :: 0x100057a;
XK_Armenian_JE :: 0x100054b;
XK_Armenian_je :: 0x100057b;
XK_Armenian_RA :: 0x100054c;
XK_Armenian_ra :: 0x100057c;
XK_Armenian_SE :: 0x100054d;
XK_Armenian_se :: 0x100057d;
XK_Armenian_VEV :: 0x100054e;
XK_Armenian_vev :: 0x100057e;
XK_Armenian_TYUN :: 0x100054f;
XK_Armenian_tyun :: 0x100057f;
XK_Armenian_RE :: 0x1000550;
XK_Armenian_re :: 0x1000580;
XK_Armenian_TSO :: 0x1000551;
XK_Armenian_tso :: 0x1000581;
XK_Armenian_VYUN :: 0x1000552;
XK_Armenian_vyun :: 0x1000582;
XK_Armenian_PYUR :: 0x1000553;
XK_Armenian_pyur :: 0x1000583;
XK_Armenian_KE :: 0x1000554;
XK_Armenian_ke :: 0x1000584;
XK_Armenian_O :: 0x1000555;
XK_Armenian_o :: 0x1000585;
XK_Armenian_FE :: 0x1000556;
XK_Armenian_fe :: 0x1000586;
XK_Armenian_apostrophe :: 0x100055a;

XK_Georgian_an :: 0x10010d0;
XK_Georgian_ban :: 0x10010d1;
XK_Georgian_gan :: 0x10010d2;
XK_Georgian_don :: 0x10010d3;
XK_Georgian_en :: 0x10010d4;
XK_Georgian_vin :: 0x10010d5;
XK_Georgian_zen :: 0x10010d6;
XK_Georgian_tan :: 0x10010d7;
XK_Georgian_in :: 0x10010d8;
XK_Georgian_kan :: 0x10010d9;
XK_Georgian_las :: 0x10010da;
XK_Georgian_man :: 0x10010db;
XK_Georgian_nar :: 0x10010dc;
XK_Georgian_on :: 0x10010dd;
XK_Georgian_par :: 0x10010de;
XK_Georgian_zhar :: 0x10010df;
XK_Georgian_rae :: 0x10010e0;
XK_Georgian_san :: 0x10010e1;
XK_Georgian_tar :: 0x10010e2;
XK_Georgian_un :: 0x10010e3;
XK_Georgian_phar :: 0x10010e4;
XK_Georgian_khar :: 0x10010e5;
XK_Georgian_ghan :: 0x10010e6;
XK_Georgian_qar :: 0x10010e7;
XK_Georgian_shin :: 0x10010e8;
XK_Georgian_chin :: 0x10010e9;
XK_Georgian_can :: 0x10010ea;
XK_Georgian_jil :: 0x10010eb;
XK_Georgian_cil :: 0x10010ec;
XK_Georgian_char :: 0x10010ed;
XK_Georgian_xan :: 0x10010ee;
XK_Georgian_jhan :: 0x10010ef;
XK_Georgian_hae :: 0x10010f0;
XK_Georgian_he :: 0x10010f1;
XK_Georgian_hie :: 0x10010f2;
XK_Georgian_we :: 0x10010f3;
XK_Georgian_har :: 0x10010f4;
XK_Georgian_hoe :: 0x10010f5;
XK_Georgian_fi :: 0x10010f6;

XK_Xabovedot :: 0x1001e8a;
XK_Ibreve :: 0x100012c;
XK_Zstroke :: 0x10001b5;
XK_Gcaron :: 0x10001e6;
XK_Ocaron :: 0x10001d1;
XK_Obarred :: 0x100019f;
XK_xabovedot :: 0x1001e8b;
XK_ibreve :: 0x100012d;
XK_zstroke :: 0x10001b6;
XK_gcaron :: 0x10001e7;
XK_ocaron :: 0x10001d2;
XK_obarred :: 0x1000275;
XK_SCHWA :: 0x100018f;
XK_schwa :: 0x1000259;
XK_EZH :: 0x10001b7;
XK_ezh :: 0x1000292;

XK_Lbelowdot :: 0x1001e36;
XK_lbelowdot :: 0x1001e37;

XK_Abelowdot :: 0x1001ea0;
XK_abelowdot :: 0x1001ea1;
XK_Ahook :: 0x1001ea2;
XK_ahook :: 0x1001ea3;
XK_Acircumflexacute :: 0x1001ea4;
XK_acircumflexacute :: 0x1001ea5;
XK_Acircumflexgrave :: 0x1001ea6;
XK_acircumflexgrave :: 0x1001ea7;
XK_Acircumflexhook :: 0x1001ea8;
XK_acircumflexhook :: 0x1001ea9;
XK_Acircumflextilde :: 0x1001eaa;
XK_acircumflextilde :: 0x1001eab;
XK_Acircumflexbelowdot :: 0x1001eac;
XK_acircumflexbelowdot :: 0x1001ead;
XK_Abreveacute :: 0x1001eae;
XK_abreveacute :: 0x1001eaf;
XK_Abrevegrave :: 0x1001eb0;
XK_abrevegrave :: 0x1001eb1;
XK_Abrevehook :: 0x1001eb2;
XK_abrevehook :: 0x1001eb3;
XK_Abrevetilde :: 0x1001eb4;
XK_abrevetilde :: 0x1001eb5;
XK_Abrevebelowdot :: 0x1001eb6;
XK_abrevebelowdot :: 0x1001eb7;
XK_Ebelowdot :: 0x1001eb8;
XK_ebelowdot :: 0x1001eb9;
XK_Ehook :: 0x1001eba;
XK_ehook :: 0x1001ebb;
XK_Etilde :: 0x1001ebc;
XK_etilde :: 0x1001ebd;
XK_Ecircumflexacute :: 0x1001ebe;
XK_ecircumflexacute :: 0x1001ebf;
XK_Ecircumflexgrave :: 0x1001ec0;
XK_ecircumflexgrave :: 0x1001ec1;
XK_Ecircumflexhook :: 0x1001ec2;
XK_ecircumflexhook :: 0x1001ec3;
XK_Ecircumflextilde :: 0x1001ec4;
XK_ecircumflextilde :: 0x1001ec5;
XK_Ecircumflexbelowdot :: 0x1001ec6;
XK_ecircumflexbelowdot :: 0x1001ec7;
XK_Ihook :: 0x1001ec8;
XK_ihook :: 0x1001ec9;
XK_Ibelowdot :: 0x1001eca;
XK_ibelowdot :: 0x1001ecb;
XK_Obelowdot :: 0x1001ecc;
XK_obelowdot :: 0x1001ecd;
XK_Ohook :: 0x1001ece;
XK_ohook :: 0x1001ecf;
XK_Ocircumflexacute :: 0x1001ed0;
XK_ocircumflexacute :: 0x1001ed1;
XK_Ocircumflexgrave :: 0x1001ed2;
XK_ocircumflexgrave :: 0x1001ed3;
XK_Ocircumflexhook :: 0x1001ed4;
XK_ocircumflexhook :: 0x1001ed5;
XK_Ocircumflextilde :: 0x1001ed6;
XK_ocircumflextilde :: 0x1001ed7;
XK_Ocircumflexbelowdot :: 0x1001ed8;
XK_ocircumflexbelowdot :: 0x1001ed9;
XK_Ohornacute :: 0x1001eda;
XK_ohornacute :: 0x1001edb;
XK_Ohorngrave :: 0x1001edc;
XK_ohorngrave :: 0x1001edd;
XK_Ohornhook :: 0x1001ede;
XK_ohornhook :: 0x1001edf;
XK_Ohorntilde :: 0x1001ee0;
XK_ohorntilde :: 0x1001ee1;
XK_Ohornbelowdot :: 0x1001ee2;
XK_ohornbelowdot :: 0x1001ee3;
XK_Ubelowdot :: 0x1001ee4;
XK_ubelowdot :: 0x1001ee5;
XK_Uhook :: 0x1001ee6;
XK_uhook :: 0x1001ee7;
XK_Uhornacute :: 0x1001ee8;
XK_uhornacute :: 0x1001ee9;
XK_Uhorngrave :: 0x1001eea;
XK_uhorngrave :: 0x1001eeb;
XK_Uhornhook :: 0x1001eec;
XK_uhornhook :: 0x1001eed;
XK_Uhorntilde :: 0x1001eee;
XK_uhorntilde :: 0x1001eef;
XK_Uhornbelowdot :: 0x1001ef0;
XK_uhornbelowdot :: 0x1001ef1;
XK_Ybelowdot :: 0x1001ef4;
XK_ybelowdot :: 0x1001ef5;
XK_Yhook :: 0x1001ef6;
XK_yhook :: 0x1001ef7;
XK_Ytilde :: 0x1001ef8;
XK_ytilde :: 0x1001ef9;
XK_Ohorn :: 0x10001a0;
XK_ohorn :: 0x10001a1;
XK_Uhorn :: 0x10001af;
XK_uhorn :: 0x10001b0;
XK_combining_tilde :: 0x1000303;
XK_combining_grave :: 0x1000300;
XK_combining_acute :: 0x1000301;
XK_combining_hook :: 0x1000309;
XK_combining_belowdot :: 0x1000323;

XK_EcuSign :: 0x10020a0;
XK_ColonSign :: 0x10020a1;
XK_CruzeiroSign :: 0x10020a2;
XK_FFrancSign :: 0x10020a3;
XK_LiraSign :: 0x10020a4;
XK_MillSign :: 0x10020a5;
XK_NairaSign :: 0x10020a6;
XK_PesetaSign :: 0x10020a7;
XK_RupeeSign :: 0x10020a8;
XK_WonSign :: 0x10020a9;
XK_NewSheqelSign :: 0x10020aa;
XK_DongSign :: 0x10020ab;
XK_EuroSign :: 0x20ac;

XK_zerosuperior :: 0x1002070;
XK_foursuperior :: 0x1002074;
XK_fivesuperior :: 0x1002075;
XK_sixsuperior :: 0x1002076;
XK_sevensuperior :: 0x1002077;
XK_eightsuperior :: 0x1002078;
XK_ninesuperior :: 0x1002079;
XK_zerosubscript :: 0x1002080;
XK_onesubscript :: 0x1002081;
XK_twosubscript :: 0x1002082;
XK_threesubscript :: 0x1002083;
XK_foursubscript :: 0x1002084;
XK_fivesubscript :: 0x1002085;
XK_sixsubscript :: 0x1002086;
XK_sevensubscript :: 0x1002087;
XK_eightsubscript :: 0x1002088;
XK_ninesubscript :: 0x1002089;
XK_partdifferential :: 0x1002202;
XK_emptyset :: 0x1002205;
XK_elementof :: 0x1002208;
XK_notelementof :: 0x1002209;
XK_containsas :: 0x100220b;
XK_squareroot :: 0x100221a;
XK_cuberoot :: 0x100221b;
XK_fourthroot :: 0x100221c;
XK_dintegral :: 0x100222c;
XK_tintegral :: 0x100222d;
XK_because :: 0x1002235;
XK_approxeq :: 0x1002248;
XK_notapproxeq :: 0x1002247;
XK_notidentical :: 0x1002262;
XK_stricteq :: 0x1002263;

XK_braille_dot_1 :: 0xfff1;
XK_braille_dot_2 :: 0xfff2;
XK_braille_dot_3 :: 0xfff3;
XK_braille_dot_4 :: 0xfff4;
XK_braille_dot_5 :: 0xfff5;
XK_braille_dot_6 :: 0xfff6;
XK_braille_dot_7 :: 0xfff7;
XK_braille_dot_8 :: 0xfff8;
XK_braille_dot_9 :: 0xfff9;
XK_braille_dot_10 :: 0xfffa;
XK_braille_blank :: 0x1002800;
XK_braille_dots_1 :: 0x1002801;
XK_braille_dots_2 :: 0x1002802;
XK_braille_dots_12 :: 0x1002803;
XK_braille_dots_3 :: 0x1002804;
XK_braille_dots_13 :: 0x1002805;
XK_braille_dots_23 :: 0x1002806;
XK_braille_dots_123 :: 0x1002807;
XK_braille_dots_4 :: 0x1002808;
XK_braille_dots_14 :: 0x1002809;
XK_braille_dots_24 :: 0x100280a;
XK_braille_dots_124 :: 0x100280b;
XK_braille_dots_34 :: 0x100280c;
XK_braille_dots_134 :: 0x100280d;
XK_braille_dots_234 :: 0x100280e;
XK_braille_dots_1234 :: 0x100280f;
XK_braille_dots_5 :: 0x1002810;
XK_braille_dots_15 :: 0x1002811;
XK_braille_dots_25 :: 0x1002812;
XK_braille_dots_125 :: 0x1002813;
XK_braille_dots_35 :: 0x1002814;
XK_braille_dots_135 :: 0x1002815;
XK_braille_dots_235 :: 0x1002816;
XK_braille_dots_1235 :: 0x1002817;
XK_braille_dots_45 :: 0x1002818;
XK_braille_dots_145 :: 0x1002819;
XK_braille_dots_245 :: 0x100281a;
XK_braille_dots_1245 :: 0x100281b;
XK_braille_dots_345 :: 0x100281c;
XK_braille_dots_1345 :: 0x100281d;
XK_braille_dots_2345 :: 0x100281e;
XK_braille_dots_12345 :: 0x100281f;
XK_braille_dots_6 :: 0x1002820;
XK_braille_dots_16 :: 0x1002821;
XK_braille_dots_26 :: 0x1002822;
XK_braille_dots_126 :: 0x1002823;
XK_braille_dots_36 :: 0x1002824;
XK_braille_dots_136 :: 0x1002825;
XK_braille_dots_236 :: 0x1002826;
XK_braille_dots_1236 :: 0x1002827;
XK_braille_dots_46 :: 0x1002828;
XK_braille_dots_146 :: 0x1002829;
XK_braille_dots_246 :: 0x100282a;
XK_braille_dots_1246 :: 0x100282b;
XK_braille_dots_346 :: 0x100282c;
XK_braille_dots_1346 :: 0x100282d;
XK_braille_dots_2346 :: 0x100282e;
XK_braille_dots_12346 :: 0x100282f;
XK_braille_dots_56 :: 0x1002830;
XK_braille_dots_156 :: 0x1002831;
XK_braille_dots_256 :: 0x1002832;
XK_braille_dots_1256 :: 0x1002833;
XK_braille_dots_356 :: 0x1002834;
XK_braille_dots_1356 :: 0x1002835;
XK_braille_dots_2356 :: 0x1002836;
XK_braille_dots_12356 :: 0x1002837;
XK_braille_dots_456 :: 0x1002838;
XK_braille_dots_1456 :: 0x1002839;
XK_braille_dots_2456 :: 0x100283a;
XK_braille_dots_12456 :: 0x100283b;
XK_braille_dots_3456 :: 0x100283c;
XK_braille_dots_13456 :: 0x100283d;
XK_braille_dots_23456 :: 0x100283e;
XK_braille_dots_123456 :: 0x100283f;
XK_braille_dots_7 :: 0x1002840;
XK_braille_dots_17 :: 0x1002841;
XK_braille_dots_27 :: 0x1002842;
XK_braille_dots_127 :: 0x1002843;
XK_braille_dots_37 :: 0x1002844;
XK_braille_dots_137 :: 0x1002845;
XK_braille_dots_237 :: 0x1002846;
XK_braille_dots_1237 :: 0x1002847;
XK_braille_dots_47 :: 0x1002848;
XK_braille_dots_147 :: 0x1002849;
XK_braille_dots_247 :: 0x100284a;
XK_braille_dots_1247 :: 0x100284b;
XK_braille_dots_347 :: 0x100284c;
XK_braille_dots_1347 :: 0x100284d;
XK_braille_dots_2347 :: 0x100284e;
XK_braille_dots_12347 :: 0x100284f;
XK_braille_dots_57 :: 0x1002850;
XK_braille_dots_157 :: 0x1002851;
XK_braille_dots_257 :: 0x1002852;
XK_braille_dots_1257 :: 0x1002853;
XK_braille_dots_357 :: 0x1002854;
XK_braille_dots_1357 :: 0x1002855;
XK_braille_dots_2357 :: 0x1002856;
XK_braille_dots_12357 :: 0x1002857;
XK_braille_dots_457 :: 0x1002858;
XK_braille_dots_1457 :: 0x1002859;
XK_braille_dots_2457 :: 0x100285a;
XK_braille_dots_12457 :: 0x100285b;
XK_braille_dots_3457 :: 0x100285c;
XK_braille_dots_13457 :: 0x100285d;
XK_braille_dots_23457 :: 0x100285e;
XK_braille_dots_123457 :: 0x100285f;
XK_braille_dots_67 :: 0x1002860;
XK_braille_dots_167 :: 0x1002861;
XK_braille_dots_267 :: 0x1002862;
XK_braille_dots_1267 :: 0x1002863;
XK_braille_dots_367 :: 0x1002864;
XK_braille_dots_1367 :: 0x1002865;
XK_braille_dots_2367 :: 0x1002866;
XK_braille_dots_12367 :: 0x1002867;
XK_braille_dots_467 :: 0x1002868;
XK_braille_dots_1467 :: 0x1002869;
XK_braille_dots_2467 :: 0x100286a;
XK_braille_dots_12467 :: 0x100286b;
XK_braille_dots_3467 :: 0x100286c;
XK_braille_dots_13467 :: 0x100286d;
XK_braille_dots_23467 :: 0x100286e;
XK_braille_dots_123467 :: 0x100286f;
XK_braille_dots_567 :: 0x1002870;
XK_braille_dots_1567 :: 0x1002871;
XK_braille_dots_2567 :: 0x1002872;
XK_braille_dots_12567 :: 0x1002873;
XK_braille_dots_3567 :: 0x1002874;
XK_braille_dots_13567 :: 0x1002875;
XK_braille_dots_23567 :: 0x1002876;
XK_braille_dots_123567 :: 0x1002877;
XK_braille_dots_4567 :: 0x1002878;
XK_braille_dots_14567 :: 0x1002879;
XK_braille_dots_24567 :: 0x100287a;
XK_braille_dots_124567 :: 0x100287b;
XK_braille_dots_34567 :: 0x100287c;
XK_braille_dots_134567 :: 0x100287d;
XK_braille_dots_234567 :: 0x100287e;
XK_braille_dots_1234567 :: 0x100287f;
XK_braille_dots_8 :: 0x1002880;
XK_braille_dots_18 :: 0x1002881;
XK_braille_dots_28 :: 0x1002882;
XK_braille_dots_128 :: 0x1002883;
XK_braille_dots_38 :: 0x1002884;
XK_braille_dots_138 :: 0x1002885;
XK_braille_dots_238 :: 0x1002886;
XK_braille_dots_1238 :: 0x1002887;
XK_braille_dots_48 :: 0x1002888;
XK_braille_dots_148 :: 0x1002889;
XK_braille_dots_248 :: 0x100288a;
XK_braille_dots_1248 :: 0x100288b;
XK_braille_dots_348 :: 0x100288c;
XK_braille_dots_1348 :: 0x100288d;
XK_braille_dots_2348 :: 0x100288e;
XK_braille_dots_12348 :: 0x100288f;
XK_braille_dots_58 :: 0x1002890;
XK_braille_dots_158 :: 0x1002891;
XK_braille_dots_258 :: 0x1002892;
XK_braille_dots_1258 :: 0x1002893;
XK_braille_dots_358 :: 0x1002894;
XK_braille_dots_1358 :: 0x1002895;
XK_braille_dots_2358 :: 0x1002896;
XK_braille_dots_12358 :: 0x1002897;
XK_braille_dots_458 :: 0x1002898;
XK_braille_dots_1458 :: 0x1002899;
XK_braille_dots_2458 :: 0x100289a;
XK_braille_dots_12458 :: 0x100289b;
XK_braille_dots_3458 :: 0x100289c;
XK_braille_dots_13458 :: 0x100289d;
XK_braille_dots_23458 :: 0x100289e;
XK_braille_dots_123458 :: 0x100289f;
XK_braille_dots_68 :: 0x10028a0;
XK_braille_dots_168 :: 0x10028a1;
XK_braille_dots_268 :: 0x10028a2;
XK_braille_dots_1268 :: 0x10028a3;
XK_braille_dots_368 :: 0x10028a4;
XK_braille_dots_1368 :: 0x10028a5;
XK_braille_dots_2368 :: 0x10028a6;
XK_braille_dots_12368 :: 0x10028a7;
XK_braille_dots_468 :: 0x10028a8;
XK_braille_dots_1468 :: 0x10028a9;
XK_braille_dots_2468 :: 0x10028aa;
XK_braille_dots_12468 :: 0x10028ab;
XK_braille_dots_3468 :: 0x10028ac;
XK_braille_dots_13468 :: 0x10028ad;
XK_braille_dots_23468 :: 0x10028ae;
XK_braille_dots_123468 :: 0x10028af;
XK_braille_dots_568 :: 0x10028b0;
XK_braille_dots_1568 :: 0x10028b1;
XK_braille_dots_2568 :: 0x10028b2;
XK_braille_dots_12568 :: 0x10028b3;
XK_braille_dots_3568 :: 0x10028b4;
XK_braille_dots_13568 :: 0x10028b5;
XK_braille_dots_23568 :: 0x10028b6;
XK_braille_dots_123568 :: 0x10028b7;
XK_braille_dots_4568 :: 0x10028b8;
XK_braille_dots_14568 :: 0x10028b9;
XK_braille_dots_24568 :: 0x10028ba;
XK_braille_dots_124568 :: 0x10028bb;
XK_braille_dots_34568 :: 0x10028bc;
XK_braille_dots_134568 :: 0x10028bd;
XK_braille_dots_234568 :: 0x10028be;
XK_braille_dots_1234568 :: 0x10028bf;
XK_braille_dots_78 :: 0x10028c0;
XK_braille_dots_178 :: 0x10028c1;
XK_braille_dots_278 :: 0x10028c2;
XK_braille_dots_1278 :: 0x10028c3;
XK_braille_dots_378 :: 0x10028c4;
XK_braille_dots_1378 :: 0x10028c5;
XK_braille_dots_2378 :: 0x10028c6;
XK_braille_dots_12378 :: 0x10028c7;
XK_braille_dots_478 :: 0x10028c8;
XK_braille_dots_1478 :: 0x10028c9;
XK_braille_dots_2478 :: 0x10028ca;
XK_braille_dots_12478 :: 0x10028cb;
XK_braille_dots_3478 :: 0x10028cc;
XK_braille_dots_13478 :: 0x10028cd;
XK_braille_dots_23478 :: 0x10028ce;
XK_braille_dots_123478 :: 0x10028cf;
XK_braille_dots_578 :: 0x10028d0;
XK_braille_dots_1578 :: 0x10028d1;
XK_braille_dots_2578 :: 0x10028d2;
XK_braille_dots_12578 :: 0x10028d3;
XK_braille_dots_3578 :: 0x10028d4;
XK_braille_dots_13578 :: 0x10028d5;
XK_braille_dots_23578 :: 0x10028d6;
XK_braille_dots_123578 :: 0x10028d7;
XK_braille_dots_4578 :: 0x10028d8;
XK_braille_dots_14578 :: 0x10028d9;
XK_braille_dots_24578 :: 0x10028da;
XK_braille_dots_124578 :: 0x10028db;
XK_braille_dots_34578 :: 0x10028dc;
XK_braille_dots_134578 :: 0x10028dd;
XK_braille_dots_234578 :: 0x10028de;
XK_braille_dots_1234578 :: 0x10028df;
XK_braille_dots_678 :: 0x10028e0;
XK_braille_dots_1678 :: 0x10028e1;
XK_braille_dots_2678 :: 0x10028e2;
XK_braille_dots_12678 :: 0x10028e3;
XK_braille_dots_3678 :: 0x10028e4;
XK_braille_dots_13678 :: 0x10028e5;
XK_braille_dots_23678 :: 0x10028e6;
XK_braille_dots_123678 :: 0x10028e7;
XK_braille_dots_4678 :: 0x10028e8;
XK_braille_dots_14678 :: 0x10028e9;
XK_braille_dots_24678 :: 0x10028ea;
XK_braille_dots_124678 :: 0x10028eb;
XK_braille_dots_34678 :: 0x10028ec;
XK_braille_dots_134678 :: 0x10028ed;
XK_braille_dots_234678 :: 0x10028ee;
XK_braille_dots_1234678 :: 0x10028ef;
XK_braille_dots_5678 :: 0x10028f0;
XK_braille_dots_15678 :: 0x10028f1;
XK_braille_dots_25678 :: 0x10028f2;
XK_braille_dots_125678 :: 0x10028f3;
XK_braille_dots_35678 :: 0x10028f4;
XK_braille_dots_135678 :: 0x10028f5;
XK_braille_dots_235678 :: 0x10028f6;
XK_braille_dots_1235678 :: 0x10028f7;
XK_braille_dots_45678 :: 0x10028f8;
XK_braille_dots_145678 :: 0x10028f9;
XK_braille_dots_245678 :: 0x10028fa;
XK_braille_dots_1245678 :: 0x10028fb;
XK_braille_dots_345678 :: 0x10028fc;
XK_braille_dots_1345678 :: 0x10028fd;
XK_braille_dots_2345678 :: 0x10028fe;
XK_braille_dots_12345678 :: 0x10028ff;

XK_Sinh_ng :: 0x1000d82;
XK_Sinh_h2 :: 0x1000d83;
XK_Sinh_a :: 0x1000d85;
XK_Sinh_aa :: 0x1000d86;
XK_Sinh_ae :: 0x1000d87;
XK_Sinh_aee :: 0x1000d88;
XK_Sinh_i :: 0x1000d89;
XK_Sinh_ii :: 0x1000d8a;
XK_Sinh_u :: 0x1000d8b;
XK_Sinh_uu :: 0x1000d8c;
XK_Sinh_ri :: 0x1000d8d;
XK_Sinh_rii :: 0x1000d8e;
XK_Sinh_lu :: 0x1000d8f;
XK_Sinh_luu :: 0x1000d90;
XK_Sinh_e :: 0x1000d91;
XK_Sinh_ee :: 0x1000d92;
XK_Sinh_ai :: 0x1000d93;
XK_Sinh_o :: 0x1000d94;
XK_Sinh_oo :: 0x1000d95;
XK_Sinh_au :: 0x1000d96;
XK_Sinh_ka :: 0x1000d9a;
XK_Sinh_kha :: 0x1000d9b;
XK_Sinh_ga :: 0x1000d9c;
XK_Sinh_gha :: 0x1000d9d;
XK_Sinh_ng2 :: 0x1000d9e;
XK_Sinh_nga :: 0x1000d9f;
XK_Sinh_ca :: 0x1000da0;
XK_Sinh_cha :: 0x1000da1;
XK_Sinh_ja :: 0x1000da2;
XK_Sinh_jha :: 0x1000da3;
XK_Sinh_nya :: 0x1000da4;
XK_Sinh_jnya :: 0x1000da5;
XK_Sinh_nja :: 0x1000da6;
XK_Sinh_tta :: 0x1000da7;
XK_Sinh_ttha :: 0x1000da8;
XK_Sinh_dda :: 0x1000da9;
XK_Sinh_ddha :: 0x1000daa;
XK_Sinh_nna :: 0x1000dab;
XK_Sinh_ndda :: 0x1000dac;
XK_Sinh_tha :: 0x1000dad;
XK_Sinh_thha :: 0x1000dae;
XK_Sinh_dha :: 0x1000daf;
XK_Sinh_dhha :: 0x1000db0;
XK_Sinh_na :: 0x1000db1;
XK_Sinh_ndha :: 0x1000db3;
XK_Sinh_pa :: 0x1000db4;
XK_Sinh_pha :: 0x1000db5;
XK_Sinh_ba :: 0x1000db6;
XK_Sinh_bha :: 0x1000db7;
XK_Sinh_ma :: 0x1000db8;
XK_Sinh_mba :: 0x1000db9;
XK_Sinh_ya :: 0x1000dba;
XK_Sinh_ra :: 0x1000dbb;
XK_Sinh_la :: 0x1000dbd;
XK_Sinh_va :: 0x1000dc0;
XK_Sinh_sha :: 0x1000dc1;
XK_Sinh_ssha :: 0x1000dc2;
XK_Sinh_sa :: 0x1000dc3;
XK_Sinh_ha :: 0x1000dc4;
XK_Sinh_lla :: 0x1000dc5;
XK_Sinh_fa :: 0x1000dc6;
XK_Sinh_al :: 0x1000dca;
XK_Sinh_aa2 :: 0x1000dcf;
XK_Sinh_ae2 :: 0x1000dd0;
XK_Sinh_aee2 :: 0x1000dd1;
XK_Sinh_i2 :: 0x1000dd2;
XK_Sinh_ii2 :: 0x1000dd3;
XK_Sinh_u2 :: 0x1000dd4;
XK_Sinh_uu2 :: 0x1000dd6;
XK_Sinh_ru2 :: 0x1000dd8;
XK_Sinh_e2 :: 0x1000dd9;
XK_Sinh_ee2 :: 0x1000dda;
XK_Sinh_ai2 :: 0x1000ddb;
XK_Sinh_o2 :: 0x1000ddc;
XK_Sinh_oo2 :: 0x1000ddd;
XK_Sinh_au2 :: 0x1000dde;
XK_Sinh_lu2 :: 0x1000ddf;
XK_Sinh_ruu2 :: 0x1000df2;
XK_Sinh_luu2 :: 0x1000df3;
XK_Sinh_kunddaliya :: 0x1000df4;

NoValue :: 0x0000;
XValue :: 0x0001;
YValue :: 0x0002;
WidthValue :: 0x0004;
HeightValue :: 0x0008;
AllValues :: 0x000F;
XNegative :: 0x0010;
YNegative :: 0x0020;

USPosition :: 1 << 0;
USSize :: 1 << 1;

PPosition :: 1 << 2;
PSize :: 1 << 3;
PMinSize :: 1 << 4;
PMaxSize :: 1 << 5;
PResizeInc :: 1 << 6;
PAspect :: 1 << 7;
PBaseSize :: 1 << 8;
PWinGravity :: 1 << 9;

PAllHints :: PPosition | PSize | PMinSize | PMaxSize | PResizeInc | PAspect;

InputHint :: 1 << 0;
StateHint :: 1 << 1;
IconPixmapHint :: 1 << 2;
IconWindowHint :: 1 << 3;
IconPositionHint :: 1 << 4;
IconMaskHint :: 1 << 5;
WindowGroupHint :: 1 << 6;
AllHints :: InputHint | StateHint | IconPixmapHint | IconWindowHint | IconPositionHint | IconMaskHint | WindowGroupHint;
XUrgencyHint :: 1 << 8;

WithdrawnState :: 0;
NormalState :: 1;
IconicState :: 3;

DontCareState :: 0;
ZoomState :: 2;
InactiveState :: 4;

XNoMemory :: -1;
XLocaleNotSupported :: -2;
XConverterNotFound :: -3;

RectangleOut :: 0;
RectangleIn :: 1;
RectanglePart :: 2;

VisualNoMask :: 0x0;
VisualIDMask :: 0x1;
VisualScreenMask :: 0x2;
VisualDepthMask :: 0x4;
VisualClassMask :: 0x8;
VisualRedMaskMask :: 0x10;
VisualGreenMaskMask :: 0x20;
VisualBlueMaskMask :: 0x40;
VisualColormapSizeMask :: 0x80;
VisualBitsPerRGBMask :: 0x100;
VisualAllMask :: 0x1FF;

ReleaseByFreeingColormap :: cast(XID) 1;

BitmapSuccess :: 0;
BitmapOpenFailed :: 1;
BitmapFileInvalid :: 2;
BitmapNoMemory :: 3;

XCSUCCESS :: 0;
XCNOMEM :: 1;
XCNOENT :: 2;

XATOM_H :: 1;

XA_PRIMARY :: cast(Atom) 1;
XA_SECONDARY :: cast(Atom) 2;
XA_ARC :: cast(Atom) 3;
XA_ATOM :: cast(Atom) 4;
XA_BITMAP :: cast(Atom) 5;
XA_CARDINAL :: cast(Atom) 6;
XA_COLORMAP :: cast(Atom) 7;
XA_CURSOR :: cast(Atom) 8;
XA_CUT_BUFFER0 :: cast(Atom) 9;
XA_CUT_BUFFER1 :: cast(Atom) 10;
XA_CUT_BUFFER2 :: cast(Atom) 11;
XA_CUT_BUFFER3 :: cast(Atom) 12;
XA_CUT_BUFFER4 :: cast(Atom) 13;
XA_CUT_BUFFER5 :: cast(Atom) 14;
XA_CUT_BUFFER6 :: cast(Atom) 15;
XA_CUT_BUFFER7 :: cast(Atom) 16;
XA_DRAWABLE :: cast(Atom) 17;
XA_FONT :: cast(Atom) 18;
XA_INTEGER :: cast(Atom) 19;
XA_PIXMAP :: cast(Atom) 20;
XA_POINT :: cast(Atom) 21;
XA_RECTANGLE :: cast(Atom) 22;
XA_RESOURCE_MANAGER :: cast(Atom) 23;
XA_RGB_COLOR_MAP :: cast(Atom) 24;
XA_RGB_BEST_MAP :: cast(Atom) 25;
XA_RGB_BLUE_MAP :: cast(Atom) 26;
XA_RGB_DEFAULT_MAP :: cast(Atom) 27;
XA_RGB_GRAY_MAP :: cast(Atom) 28;
XA_RGB_GREEN_MAP :: cast(Atom) 29;
XA_RGB_RED_MAP :: cast(Atom) 30;
XA_STRING :: cast(Atom) 31;
XA_VISUALID :: cast(Atom) 32;
XA_WINDOW :: cast(Atom) 33;
XA_WM_COMMAND :: cast(Atom) 34;
XA_WM_HINTS :: cast(Atom) 35;
XA_WM_CLIENT_MACHINE :: cast(Atom) 36;
XA_WM_ICON_NAME :: cast(Atom) 37;
XA_WM_ICON_SIZE :: cast(Atom) 38;
XA_WM_NAME :: cast(Atom) 39;
XA_WM_NORMAL_HINTS :: cast(Atom) 40;
XA_WM_SIZE_HINTS :: cast(Atom) 41;
XA_WM_ZOOM_HINTS :: cast(Atom) 42;
XA_MIN_SPACE :: cast(Atom) 43;
XA_NORM_SPACE :: cast(Atom) 44;
XA_MAX_SPACE :: cast(Atom) 45;
XA_END_SPACE :: cast(Atom) 46;
XA_SUPERSCRIPT_X :: cast(Atom) 47;
XA_SUPERSCRIPT_Y :: cast(Atom) 48;
XA_SUBSCRIPT_X :: cast(Atom) 49;
XA_SUBSCRIPT_Y :: cast(Atom) 50;
XA_UNDERLINE_POSITION :: cast(Atom) 51;
XA_UNDERLINE_THICKNESS :: cast(Atom) 52;
XA_STRIKEOUT_ASCENT :: cast(Atom) 53;
XA_STRIKEOUT_DESCENT :: cast(Atom) 54;
XA_ITALIC_ANGLE :: cast(Atom) 55;
XA_X_HEIGHT :: cast(Atom) 56;
XA_QUAD_WIDTH :: cast(Atom) 57;
XA_WEIGHT :: cast(Atom) 58;
XA_POINT_SIZE :: cast(Atom) 59;
XA_RESOLUTION :: cast(Atom) 60;
XA_COPYRIGHT :: cast(Atom) 61;
XA_NOTICE :: cast(Atom) 62;
XA_FONT_NAME :: cast(Atom) 63;
XA_FAMILY_NAME :: cast(Atom) 64;
XA_FULL_NAME :: cast(Atom) 65;
XA_CAP_HEIGHT :: cast(Atom) 66;
XA_WM_CLASS :: cast(Atom) 67;
XA_WM_TRANSIENT_FOR :: cast(Atom) 68;

XA_LAST_PREDEFINED :: cast(Atom) 68;

NULLQUARK :: cast(XrmQuark) 0;

NULLSTRING :: cast(XrmString) 0;

XrmEnumAllLevels :: 0;
XrmEnumOneLevel :: 1;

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

_Xmblen :: (str: *u8, len: s32) -> s32 #foreign libX11;

XPointer :: *void;

/*
* Extensions need a way to hang private data on some structures.
*/
_XExtData :: struct {
    number:       s32; /* number returned by XRegisterExtension */
    next:         *_XExtData; /* next item on list of data for structure */
    free_private: #type (extension: *_XExtData) -> s32 #c_call;
    private_data: XPointer; /* data private to this extension. */
}

XExtData :: _XExtData;

/*
* This file contains structures used by the extension mechanism.
*/
XExtCodes :: struct {
    extension:    s32; /* extension number */
    major_opcode: s32; /* major op-code assigned by server */
    first_event:  s32; /* first event number for the extension */
    first_error:  s32; /* first error number for the extension */
}

/*
* Data structure for retrieving info about pixmap formats.
*/
XPixmapFormatValues :: struct {
    depth:          s32;
    bits_per_pixel: s32;
    scanline_pad:   s32;
}

/*
* Data structure for setting graphics context.
*/
XGCValues :: struct {
    function:           s32; /* logical operation */
    plane_mask:         u64; /* plane mask */
    foreground:         u64; /* foreground pixel */
    background:         u64; /* background pixel */
    line_width:         s32; /* line width */
    line_style:         s32; /* LineSolid, LineOnOffDash, LineDoubleDash */
    cap_style:          s32; /* CapNotLast, CapButt,
CapRound, CapProjecting */

    join_style:         s32; /* JoinMiter, JoinRound, JoinBevel */
    fill_style:         s32; /* FillSolid, FillTiled,
FillStippled, FillOpaqueStippled */

    fill_rule:          s32; /* EvenOddRule, WindingRule */
    arc_mode:           s32; /* ArcChord, ArcPieSlice */
    tile:               Pixmap; /* tile pixmap for tiling operations */
    stipple:            Pixmap; /* stipple 1 plane pixmap for stippling */
    ts_x_origin:        s32; /* offset for tile or stipple operations */
    ts_y_origin:        s32;
    font:               Font; /* default text font for text operations */
    subwindow_mode:     s32; /* ClipByChildren, IncludeInferiors */
    graphics_exposures: s32; /* boolean, should exposures be generated */
    clip_x_origin:      s32; /* origin for clipping */
    clip_y_origin:      s32;
    clip_mask:          Pixmap; /* bitmap clipping; other calls for rects */
    dash_offset:        s32; /* patterned/dashed line information */
    dashes:             u8;
}

_XGC :: struct {}

/*
* Graphics context.  The contents of this structure are implementation
* dependent.  A GC should be treated as opaque by application code.
*/
GC :: *_XGC;

/*
* Visual structure; contains information about colormapping possible.
*/
Visual :: struct {
    ext_data:     *XExtData; /* hook for extension to hang data */
    visualid:     VisualID; /* visual id of this visual */

    class:        s32; /* class of screen (monochrome, etc.) */

    red_mask:     u64; /* mask values */
    green_mask:   u64;
    blue_mask:    u64;
    bits_per_rgb: s32; /* log base 2 of distinct color values */
    map_entries:  s32; /* color map entries */
}

/*
* Depth structure; contains information for each possible depth.
*/
Depth :: struct {
    depth:    s32; /* this depth (Z) of the depth */
    nvisuals: s32; /* number of Visual types at this depth */
    visuals:  *Visual; /* list of visuals possible at this depth */
}

/*
* Information about the screen.  The contents of this structure are
* implementation dependent.  A Screen should be treated as opaque
* by application code.
*/
_XDisplay :: struct {}

Screen :: struct {
    ext_data:        *XExtData; /* hook for extension to hang data */
    display:         *_XDisplay; /* back pointer to display structure */
    root:            Window; /* Root window id. */
    width:           s32; /* width and height of screen */
    height:          s32;
    mwidth:          s32; /* width and height of  in millimeters */
    mheight:         s32;
    ndepths:         s32; /* number of depths possible */
    depths:          *Depth; /* list of allowable depths on the screen */
    root_depth:      s32; /* bits per pixel */
    root_visual:     *Visual; /* root visual */
    default_gc:      GC; /* GC for the root root visual */
    cmap:            Colormap; /* default color map */
    white_pixel:     u64;
    black_pixel:     u64; /* White and Black pixel values */
    max_maps:        s32; /* max and min color maps */
    min_maps:        s32;
    backing_store:   s32; /* Never, WhenMapped, Always */
    save_unders:     s32;
    root_input_mask: s64; /* initial root input mask */
}

/*
* Format structure; describes ZFormat data the screen will understand.
*/
ScreenFormat :: struct {
    ext_data:       *XExtData; /* hook for extension to hang data */
    depth:          s32; /* depth of this image format */
    bits_per_pixel: s32; /* bits/pixel at this depth */
    scanline_pad:   s32; /* scanline must padded to this multiple */
}

/*
* Data structure for setting window attributes.
*/
XSetWindowAttributes :: struct {
    background_pixmap:     Pixmap; /* background or None or ParentRelative */
    background_pixel:      u64; /* background pixel */
    border_pixmap:         Pixmap; /* border of the window */
    border_pixel:          u64; /* border pixel value */
    bit_gravity:           s32; /* one of bit gravity values */
    win_gravity:           s32; /* one of the window gravity values */
    backing_store:         s32; /* NotUseful, WhenMapped, Always */
    backing_planes:        u64; /* planes to be preserved if possible */
    backing_pixel:         u64; /* value to use in restoring planes */
    save_under:            s32; /* should bits under be saved? (popups) */
    event_mask:            s64; /* set of events that should be saved */
    do_not_propagate_mask: s64; /* set of events that should not propagate */
    override_redirect:     s32; /* boolean value for override-redirect */
    colormap:              Colormap; /* color map to be associated with window */
    cursor:                Cursor; /* cursor to be displayed (or None) */
}

XWindowAttributes :: struct {
    x:                     s32; /* location of window */
    y:                     s32;
    width:                 s32; /* width and height of window */
    height:                s32;
    border_width:          s32; /* border width of window */
    depth:                 s32; /* depth of window */
    visual:                *Visual; /* the associated visual structure */
    root:                  Window; /* root of screen containing window */

    class:                 s32; /* InputOutput, InputOnly*/

    bit_gravity:           s32; /* one of bit gravity values */
    win_gravity:           s32; /* one of the window gravity values */
    backing_store:         s32; /* NotUseful, WhenMapped, Always */
    backing_planes:        u64; /* planes to be preserved if possible */
    backing_pixel:         u64; /* value to be used when restoring planes */
    save_under:            s32; /* boolean, should bits under be saved? */
    colormap:              Colormap; /* color map to be associated with window */
    map_installed:         s32; /* boolean, is color map currently installed*/
    map_state:             s32; /* IsUnmapped, IsUnviewable, IsViewable */
    all_event_masks:       s64; /* set of events all people have interest in*/
    your_event_mask:       s64; /* my event mask */
    do_not_propagate_mask: s64; /* set of events that should not propagate */
    override_redirect:     s32; /* boolean value for override-redirect */
    screen:                *Screen; /* back pointer to correct screen */
}

/*
* Data structure for host setting; getting routines.
*
*/
XHostAddress :: struct {
    family:  s32; /* for example FamilyInternet */
    length:  s32; /* length of address, in bytes */
    address: *u8; /* pointer to where to find the bytes */
}

/*
* Data structure for ServerFamilyInterpreted addresses in host routines
*/
XServerInterpretedAddress :: struct {
    typelength:  s32; /* length of type string, in bytes */
    valuelength: s32; /* length of value string, in bytes */
    type:        *u8; /* pointer to where to find the type string */
    value:       *u8; /* pointer to where to find the address */
}

funcs :: struct {
    create_image:  #type (a0: *_XDisplay, a1: *Visual, a2: u32, a3: s32, a4: s32, a5: *u8, a6: u32, a7: u32, a8: s32, a9: s32) -> *_XImage #c_call;
    destroy_image: #type (a0: *_XImage) -> s32 #c_call;
    get_pixel:     #type (a0: *_XImage, a1: s32, a2: s32) -> u64 #c_call;
    put_pixel:     #type (a0: *_XImage, a1: s32, a2: s32, a3: u64) -> s32 #c_call;
    sub_image:     #type (a0: *_XImage, a1: s32, a2: s32, a3: u32, a4: u32) -> *_XImage #c_call;
    add_pixel:     #type (a0: *_XImage, a1: s64) -> s32 #c_call;
}

/*
* Data structure for "image" data, used by image manipulation routines.
*/
_XImage :: struct {
    width:            s32; /* size of image */
    height:           s32;
    xoffset:          s32; /* number of pixels offset in X direction */
    format:           s32; /* XYBitmap, XYPixmap, ZPixmap */
    data:             *u8; /* pointer to image data */
    byte_order:       s32; /* data byte order, LSBFirst, MSBFirst */
    bitmap_unit:      s32; /* quant. of scanline 8, 16, 32 */
    bitmap_bit_order: s32; /* LSBFirst, MSBFirst */
    bitmap_pad:       s32; /* 8, 16, 32 either XY or ZPixmap */
    depth:            s32; /* depth of image */
    bytes_per_line:   s32; /* accelerator to next line */
    bits_per_pixel:   s32; /* bits per pixel (ZPixmap) */
    red_mask:         u64; /* bits in z arrangement */
    green_mask:       u64;
    blue_mask:        u64;
    obdata:           XPointer; /* hook for the object routines to hang on */
    f:                funcs;
}

XImage :: _XImage;

/*
* Data structure for XReconfigureWindow
*/
XWindowChanges :: struct {
    x:            s32;
    y:            s32;
    width:        s32;
    height:       s32;
    border_width: s32;
    sibling:      Window;
    stack_mode:   s32;
}

/*
* Data structure used by color operations
*/
XColor :: struct {
    pixel: u64;
    red:   u16;
    green: u16;
    blue:  u16;
    flags: u8; /* do_red, do_green, do_blue */
    pad:   u8;
}

/*
* Data structures for graphics operations.  On most machines, these are
* congruent with the wire protocol structures, so reformatting the data
* can be avoided on these architectures.
*/
XSegment :: struct {
    x1: s16;
    y1: s16;
    x2: s16;
    y2: s16;
}

XPoint :: struct {
    x: s16;
    y: s16;
}

XRectangle :: struct {
    x:      s16;
    y:      s16;
    width:  u16;
    height: u16;
}

XArc :: struct {
    x:      s16;
    y:      s16;
    width:  u16;
    height: u16;
    angle1: s16;
    angle2: s16;
}

/* Data structure for XChangeKeyboardControl */
XKeyboardControl :: struct {
    key_click_percent: s32;
    bell_percent:      s32;
    bell_pitch:        s32;
    bell_duration:     s32;
    led:               s32;
    led_mode:          s32;
    key:               s32;
    auto_repeat_mode:  s32; /* On, Off, Default */
}

/* Data structure for XGetKeyboardControl */
XKeyboardState :: struct {
    key_click_percent:  s32;
    bell_percent:       s32;
    bell_pitch:         u32;
    bell_duration:      u32;
    led_mask:           u64;
    global_auto_repeat: s32;
    auto_repeats:       [32] u8;
}

/* Data structure for XGetMotionEvents.  */
XTimeCoord :: struct {
    time: Time;
    x:    s16;
    y:    s16;
}

/* Data structure for X{Set,Get}ModifierMapping */
XModifierKeymap :: struct {
    max_keypermod: s32; /* The server's max # of keys per modifier */
    modifiermap:   *KeyCode; /* An 8 by max_keypermod array of modifiers */
}

Display :: _XDisplay;

_XPrivate :: struct {}
_XrmHashBucketRec :: struct {}

_XPrivDisplay :: *struct { ext_data: *XExtData; private1: *_XPrivate; fd: s32; private2: s32; proto_major_version: s32; proto_minor_version: s32; vendor: *u8; private3: XID; private4: XID; private5: XID; private6: s32; resource_alloc: #type (a0: *_XDisplay) -> XID #c_call; byte_order: s32; bitmap_unit: s32; bitmap_pad: s32; bitmap_bit_order: s32; nformats: s32; pixmap_format: *ScreenFormat; private8: s32; release: s32; private9: *_XPrivate; private10: *_XPrivate; qlen: s32; last_request_read: u64; request: u64; private11: XPointer; private12: XPointer; private13: XPointer; private14: XPointer; max_request_size: u32; db: *_XrmHashBucketRec; private15: #type (a0: *_XDisplay) -> s32 #c_call; display_name: *u8; default_screen: s32; nscreens: s32; screens: *Screen; motion_buffer: u64; private16: u64; min_keycode: s32; max_keycode: s32; private17: XPointer; private18: XPointer; private19: s32; xdefaults: *u8; };

/*
* Definitions of specific events.
*/
XKeyEvent :: struct {
    type:        s32; /* of event */
    serial:      u64; /* # of last request processed by server */
    send_event:  s32; /* true if this came from a SendEvent request */
    display:     *Display; /* Display the event was read from */
    window:      Window; /* "event" window it is reported relative to */
    root:        Window; /* root window that the event occurred on */
    subwindow:   Window; /* child window */
    time:        Time; /* milliseconds */
    x:           s32; /* pointer x, y coordinates in event window */
    y:           s32;
    x_root:      s32; /* coordinates relative to root */
    y_root:      s32;
    state:       u32; /* key or button mask */
    keycode:     u32; /* detail */
    same_screen: s32; /* same screen flag */
}

XKeyPressedEvent :: XKeyEvent;
XKeyReleasedEvent :: XKeyEvent;

XButtonEvent :: struct {
    type:        s32; /* of event */
    serial:      u64; /* # of last request processed by server */
    send_event:  s32; /* true if this came from a SendEvent request */
    display:     *Display; /* Display the event was read from */
    window:      Window; /* "event" window it is reported relative to */
    root:        Window; /* root window that the event occurred on */
    subwindow:   Window; /* child window */
    time:        Time; /* milliseconds */
    x:           s32; /* pointer x, y coordinates in event window */
    y:           s32;
    x_root:      s32; /* coordinates relative to root */
    y_root:      s32;
    state:       u32; /* key or button mask */
    button:      u32; /* detail */
    same_screen: s32; /* same screen flag */
}

XButtonPressedEvent :: XButtonEvent;
XButtonReleasedEvent :: XButtonEvent;

XMotionEvent :: struct {
    type:        s32; /* of event */
    serial:      u64; /* # of last request processed by server */
    send_event:  s32; /* true if this came from a SendEvent request */
    display:     *Display; /* Display the event was read from */
    window:      Window; /* "event" window reported relative to */
    root:        Window; /* root window that the event occurred on */
    subwindow:   Window; /* child window */
    time:        Time; /* milliseconds */
    x:           s32; /* pointer x, y coordinates in event window */
    y:           s32;
    x_root:      s32; /* coordinates relative to root */
    y_root:      s32;
    state:       u32; /* key or button mask */
    is_hint:     u8; /* detail */
    same_screen: s32; /* same screen flag */
}

XPointerMovedEvent :: XMotionEvent;

XCrossingEvent :: struct {
    type:        s32; /* of event */
    serial:      u64; /* # of last request processed by server */
    send_event:  s32; /* true if this came from a SendEvent request */
    display:     *Display; /* Display the event was read from */
    window:      Window; /* "event" window reported relative to */
    root:        Window; /* root window that the event occurred on */
    subwindow:   Window; /* child window */
    time:        Time; /* milliseconds */
    x:           s32; /* pointer x, y coordinates in event window */
    y:           s32;
    x_root:      s32; /* coordinates relative to root */
    y_root:      s32;
    mode:        s32; /* NotifyNormal, NotifyGrab, NotifyUngrab */
    detail:      s32;

    same_screen: s32; /* same screen flag */
    focus:       s32; /* boolean focus */
    state:       u32; /* key or button mask */
}

XEnterWindowEvent :: XCrossingEvent;
XLeaveWindowEvent :: XCrossingEvent;

XFocusChangeEvent :: struct {
    type:       s32; /* FocusIn or FocusOut */
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window; /* window of event */
    mode:       s32; /* NotifyNormal, NotifyWhileGrabbed,
NotifyGrab, NotifyUngrab */

    detail:     s32;
}

XFocusInEvent :: XFocusChangeEvent;
XFocusOutEvent :: XFocusChangeEvent;

/* generated on EnterWindow and FocusIn  when KeyMapState selected */
XKeymapEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    key_vector: [32] u8;
}

XExposeEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    x:          s32;
    y:          s32;
    width:      s32;
    height:     s32;
    count:      s32; /* if non-zero, at least this many more */
}

XGraphicsExposeEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    drawable:   Drawable;
    x:          s32;
    y:          s32;
    width:      s32;
    height:     s32;
    count:      s32; /* if non-zero, at least this many more */
    major_code: s32; /* core is CopyArea or CopyPlane */
    minor_code: s32; /* not defined in the core */
}

XNoExposeEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    drawable:   Drawable;
    major_code: s32; /* core is CopyArea or CopyPlane */
    minor_code: s32; /* not defined in the core */
}

XVisibilityEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    state:      s32; /* Visibility state */
}

XCreateWindowEvent :: struct {
    type:              s32;
    serial:            u64; /* # of last request processed by server */
    send_event:        s32; /* true if this came from a SendEvent request */
    display:           *Display; /* Display the event was read from */
    parent:            Window; /* parent of the window */
    window:            Window; /* window id of window created */
    x:                 s32; /* window location */
    y:                 s32;
    width:             s32; /* size of window */
    height:            s32;
    border_width:      s32; /* border width */
    override_redirect: s32; /* creation should be overridden */
}

XDestroyWindowEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    event:      Window;
    window:     Window;
}

XUnmapEvent :: struct {
    type:           s32;
    serial:         u64; /* # of last request processed by server */
    send_event:     s32; /* true if this came from a SendEvent request */
    display:        *Display; /* Display the event was read from */
    event:          Window;
    window:         Window;
    from_configure: s32;
}

XMapEvent :: struct {
    type:              s32;
    serial:            u64; /* # of last request processed by server */
    send_event:        s32; /* true if this came from a SendEvent request */
    display:           *Display; /* Display the event was read from */
    event:             Window;
    window:            Window;
    override_redirect: s32; /* boolean, is override set... */
}

XMapRequestEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    parent:     Window;
    window:     Window;
}

XReparentEvent :: struct {
    type:              s32;
    serial:            u64; /* # of last request processed by server */
    send_event:        s32; /* true if this came from a SendEvent request */
    display:           *Display; /* Display the event was read from */
    event:             Window;
    window:            Window;
    parent:            Window;
    x:                 s32;
    y:                 s32;
    override_redirect: s32;
}

XConfigureEvent :: struct {
    type:              s32;
    serial:            u64; /* # of last request processed by server */
    send_event:        s32; /* true if this came from a SendEvent request */
    display:           *Display; /* Display the event was read from */
    event:             Window;
    window:            Window;
    x:                 s32;
    y:                 s32;
    width:             s32;
    height:            s32;
    border_width:      s32;
    above:             Window;
    override_redirect: s32;
}

XGravityEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    event:      Window;
    window:     Window;
    x:          s32;
    y:          s32;
}

XResizeRequestEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    width:      s32;
    height:     s32;
}

XConfigureRequestEvent :: struct {
    type:         s32;
    serial:       u64; /* # of last request processed by server */
    send_event:   s32; /* true if this came from a SendEvent request */
    display:      *Display; /* Display the event was read from */
    parent:       Window;
    window:       Window;
    x:            s32;
    y:            s32;
    width:        s32;
    height:       s32;
    border_width: s32;
    above:        Window;
    detail:       s32; /* Above, Below, TopIf, BottomIf, Opposite */
    value_mask:   u64;
}

XCirculateEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    event:      Window;
    window:     Window;
    place:      s32; /* PlaceOnTop, PlaceOnBottom */
}

XCirculateRequestEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    parent:     Window;
    window:     Window;
    place:      s32; /* PlaceOnTop, PlaceOnBottom */
}

XPropertyEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    atom:       Atom;
    time:       Time;
    state:      s32; /* NewValue, Deleted */
}

XSelectionClearEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    selection:  Atom;
    time:       Time;
}

XSelectionRequestEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    owner:      Window;
    requestor:  Window;
    selection:  Atom;
    target:     Atom;
    property:   Atom;
    time:       Time;
}

XSelectionEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    requestor:  Window;
    selection:  Atom;
    target:     Atom;
    property:   Atom; /* ATOM or None */
    time:       Time;
}

XColormapEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window;
    colormap:   Colormap; /* COLORMAP or None */

    new:        s32;

    state:      s32; /* ColormapInstalled, ColormapUninstalled */
}

XClientMessageEvent :: struct {
    type:         s32;
    serial:       u64; /* # of last request processed by server */
    send_event:   s32; /* true if this came from a SendEvent request */
    display:      *Display; /* Display the event was read from */
    window:       Window;
    message_type: Atom;
    format:       s32;
    data:         union {
        b: [20] u8;
        s: [10] s16;
        l: [5] s64;
    };
}

XMappingEvent :: struct {
    type:          s32;
    serial:        u64; /* # of last request processed by server */
    send_event:    s32; /* true if this came from a SendEvent request */
    display:       *Display; /* Display the event was read from */
    window:        Window; /* unused */
    request:       s32; /* one of MappingModifier, MappingKeyboard,
MappingPointer */

    first_keycode: s32; /* first keycode */
    count:         s32; /* defines range of change w. first_keycode*/
}

XErrorEvent :: struct {
    type:         s32;
    display:      *Display; /* Display the event was read from */
    resourceid:   XID; /* resource id */
    serial:       u64; /* serial number of failed request */
    error_code:   u8; /* error code of failed request */
    request_code: u8; /* Major op-code of failed request */
    minor_code:   u8; /* Minor op-code of failed request */
}

XAnyEvent :: struct {
    type:       s32;
    serial:     u64; /* # of last request processed by server */
    send_event: s32; /* true if this came from a SendEvent request */
    display:    *Display; /* Display the event was read from */
    window:     Window; /* window on which event was requested in event mask */
}

/***************************************************************
*
* GenericEvent.  This event is the standard event for all newer extensions.
*/
XGenericEvent :: struct {
    type:       s32; /* of event. Always GenericEvent */
    serial:     u64; /* # of last request processed */
    send_event: s32; /* true if from SendEvent request */
    display:    *Display; /* Display the event was read from */
    extension:  s32; /* major opcode of extension that caused the event */
    evtype:     s32; /* actual event type. */
}

XGenericEventCookie :: struct {
    type:       s32; /* of event. Always GenericEvent */
    serial:     u64; /* # of last request processed */
    send_event: s32; /* true if from SendEvent request */
    display:    *Display; /* Display the event was read from */
    extension:  s32; /* major opcode of extension that caused the event */
    evtype:     s32; /* actual event type. */
    cookie:     u32;
    data:       *void;
}

/*
* this union is defined so Xlib can always use the same sized
* event structure internally, to avoid memory fragmentation.
*/
_XEvent :: union {
    type:              s32; /* must not be changed; first element */
    xany:              XAnyEvent;
    xkey:              XKeyEvent;
    xbutton:           XButtonEvent;
    xmotion:           XMotionEvent;
    xcrossing:         XCrossingEvent;
    xfocus:            XFocusChangeEvent;
    xexpose:           XExposeEvent;
    xgraphicsexpose:   XGraphicsExposeEvent;
    xnoexpose:         XNoExposeEvent;
    xvisibility:       XVisibilityEvent;
    xcreatewindow:     XCreateWindowEvent;
    xdestroywindow:    XDestroyWindowEvent;
    xunmap:            XUnmapEvent;
    xmap:              XMapEvent;
    xmaprequest:       XMapRequestEvent;
    xreparent:         XReparentEvent;
    xconfigure:        XConfigureEvent;
    xgravity:          XGravityEvent;
    xresizerequest:    XResizeRequestEvent;
    xconfigurerequest: XConfigureRequestEvent;
    xcirculate:        XCirculateEvent;
    xcirculaterequest: XCirculateRequestEvent;
    xproperty:         XPropertyEvent;
    xselectionclear:   XSelectionClearEvent;
    xselectionrequest: XSelectionRequestEvent;
    xselection:        XSelectionEvent;
    xcolormap:         XColormapEvent;
    xclient:           XClientMessageEvent;
    xmapping:          XMappingEvent;
    xerror:            XErrorEvent;
    xkeymap:           XKeymapEvent;
    xgeneric:          XGenericEvent;
    xcookie:           XGenericEventCookie;
    pad:               [24] s64;
}

XEvent :: _XEvent;

/*
* per character font metric information.
*/
XCharStruct :: struct {
    lbearing:   s16; /* origin to left edge of raster */
    rbearing:   s16; /* origin to right edge of raster */
    width:      s16; /* advance to next char's origin */
    ascent:     s16; /* baseline to top edge of raster */
    descent:    s16; /* baseline to bottom edge of raster */
    attributes: u16; /* per char flags (not predefined) */
}

/*
* To allow arbitrary information with fonts, there are additional properties
* returned.
*/
XFontProp :: struct {
    name:   Atom;
    card32: u64;
}

XFontStruct :: struct {
    ext_data:          *XExtData; /* hook for extension to hang data */
    fid:               Font; /* Font id for this font */
    direction:         u32; /* hint about direction the font is painted */
    min_char_or_byte2: u32; /* first character */
    max_char_or_byte2: u32; /* last character */
    min_byte1:         u32; /* first row that exists */
    max_byte1:         u32; /* last row that exists */
    all_chars_exist:   s32; /* flag if all characters have non-zero size*/
    default_char:      u32; /* char to print for undefined character */
    n_properties:      s32; /* how many properties there are */
    properties:        *XFontProp; /* pointer to array of additional properties*/
    min_bounds:        XCharStruct; /* minimum bounds over all existing char*/
    max_bounds:        XCharStruct; /* maximum bounds over all existing char*/
    per_char:          *XCharStruct; /* first_char to last_char information */
    ascent:            s32; /* log. extent above baseline for spacing */
    descent:           s32; /* log. descent below baseline for spacing */
}

/*
* PolyText routines take these as arguments.
*/
XTextItem :: struct {
    chars:  *u8; /* pointer to string */
    nchars: s32; /* number of characters */
    delta:  s32; /* delta between strings */
    font:   Font; /* font to print it in, None don't change */
}

XChar2b :: struct {
    byte1: u8;
    byte2: u8;
}

XTextItem16 :: struct {
    chars:  *XChar2b; /* two byte characters */
    nchars: s32; /* number of characters */
    delta:  s32; /* delta between strings */
    font:   Font; /* font to print it in, None don't change */
}

XEDataObject :: union {
    display:       *Display;
    gc:            GC;
    visual:        *Visual;
    screen:        *Screen;
    pixmap_format: *ScreenFormat;
    font:          *XFontStruct;
}

XFontSetExtents :: struct {
    max_ink_extent:     XRectangle;
    max_logical_extent: XRectangle;
}

_XOM :: struct {}

/* unused:
typedef void (*XOMProc)();
*/
XOM :: *_XOM;
_XOC :: struct {}
XOC :: *_XOC;
XFontSet :: *_XOC;

XmbTextItem :: struct {
    chars:    *u8;
    nchars:   s32;
    delta:    s32;
    font_set: XFontSet;
}

wchar_t :: s32;

XwcTextItem :: struct {
    chars:    *wchar_t;
    nchars:   s32;
    delta:    s32;
    font_set: XFontSet;
}

XOMCharSetList :: struct {
    charset_count: s32;
    charset_list:  **u8;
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
    num_orientation: s32;
    orientation:     *XOrientation; /* Input Text description */
}

XOMFontInfo :: struct {
    num_font:         s32;
    font_struct_list: **XFontStruct;
    font_name_list:   **u8;
}

_XIM :: struct {}
XIM :: *_XIM;
_XIC :: struct {}
XIC :: *_XIC;

XIMProc :: #type (a0: XIM, a1: XPointer, a2: XPointer) -> void #c_call;

XICProc :: #type (a0: XIC, a1: XPointer, a2: XPointer) -> s32 #c_call;

XIDProc :: #type (a0: *Display, a1: XPointer, a2: XPointer) -> void #c_call;

XIMStyle :: u64;

XIMStyles :: struct {
    count_styles:     u16;
    supported_styles: *XIMStyle;
}

XVaNestedList :: *void;

XIMCallback :: struct {
    client_data: XPointer;
    callback:    XIMProc;
}

XICCallback :: struct {
    client_data: XPointer;
    callback:    XICProc;
}

XIMFeedback :: u64;

_XIMText :: struct {
    length:            u16;
    feedback:          *XIMFeedback;
    encoding_is_wchar: s32;
    _string:           union {
        multi_byte: *u8;
        wide_char:  *wchar_t;
    };
}

XIMText :: _XIMText;

XIMPreeditState :: u64;

_XIMPreeditStateNotifyCallbackStruct :: struct {
    state: XIMPreeditState;
}

XIMPreeditStateNotifyCallbackStruct :: _XIMPreeditStateNotifyCallbackStruct;

XIMResetState :: u64;

XIMStringConversionFeedback :: u64;

_XIMStringConversionText :: struct {
    length:            u16;
    feedback:          *XIMStringConversionFeedback;
    encoding_is_wchar: s32;
    _string:           union {
        mbs: *u8;
        wcs: *wchar_t;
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
    position:  XIMStringConversionPosition;
    direction: XIMCaretDirection;
    operation: XIMStringConversionOperation;
    factor:    u16;
    text:      *XIMStringConversionText;
}

XIMStringConversionCallbackStruct :: _XIMStringConversionCallbackStruct;

_XIMPreeditDrawCallbackStruct :: struct {
    caret:      s32; /* Cursor offset within pre-edit string */
    chg_first:  s32; /* Starting change position */
    chg_length: s32; /* Length of the change in character count */
    text:       *XIMText;
}

XIMPreeditDrawCallbackStruct :: _XIMPreeditDrawCallbackStruct;

XIMCaretStyle :: enum u32 {
    XIMIsInvisible :: 0;
    XIMIsPrimary   :: 1;
    XIMIsSecondary :: 2;
}

_XIMPreeditCaretCallbackStruct :: struct {
    position:  s32; /* Caret offset within pre-edit string */
    direction: XIMCaretDirection; /* Caret moves direction */
    style:     XIMCaretStyle; /* Feedback of the caret */
}

XIMPreeditCaretCallbackStruct :: _XIMPreeditCaretCallbackStruct;

XIMStatusDataType :: enum u32 {
    XIMTextType   :: 0;
    XIMBitmapType :: 1;
}

_XIMStatusDrawCallbackStruct :: struct {
    type: XIMStatusDataType;
    data: union {
        text:   *XIMText;
        bitmap: Pixmap;
    };
}

XIMStatusDrawCallbackStruct :: _XIMStatusDrawCallbackStruct;

_XIMHotKeyTrigger :: struct {
    keysym:        KeySym;
    modifier:      s32;
    modifier_mask: s32;
}

XIMHotKeyTrigger :: _XIMHotKeyTrigger;

_XIMHotKeyTriggers :: struct {
    num_hot_key: s32;
    key:         *XIMHotKeyTrigger;
}

XIMHotKeyTriggers :: _XIMHotKeyTriggers;

XIMHotKeyState :: u64;

XIMValuesList :: struct {
    count_values:     u16;
    supported_values: **u8;
}

_Xdebug: s32 #elsewhere libX11;

XLoadQueryFont :: (unk0: *Display, unk1: *u8) -> *XFontStruct #foreign libX11;

XQueryFont :: (unk0: *Display, unk1: XID) -> *XFontStruct #foreign libX11;

XGetMotionEvents :: (unk0: *Display, unk1: Window, unk2: Time, unk3: Time, unk4: *s32) -> *XTimeCoord #foreign libX11;

XDeleteModifiermapEntry :: (unk0: *XModifierKeymap, unk1: KeyCode, unk2: s32) -> *XModifierKeymap #foreign libX11;

XGetModifierMapping :: (unk0: *Display) -> *XModifierKeymap #foreign libX11;

XInsertModifiermapEntry :: (unk0: *XModifierKeymap, unk1: KeyCode, unk2: s32) -> *XModifierKeymap #foreign libX11;

XNewModifiermap :: (unk0: s32) -> *XModifierKeymap #foreign libX11;

XCreateImage :: (unk0: *Display, unk1: *Visual, unk2: u32, unk3: s32, unk4: s32, unk5: *u8, unk6: u32, unk7: u32, unk8: s32, unk9: s32) -> *XImage #foreign libX11;
XInitImage :: (unk0: *XImage) -> s32 #foreign libX11;
XGetImage :: (unk0: *Display, unk1: Drawable, unk2: s32, unk3: s32, unk4: u32, unk5: u32, unk6: u64, unk7: s32) -> *XImage #foreign libX11;
XGetSubImage :: (unk0: *Display, unk1: Drawable, unk2: s32, unk3: s32, unk4: u32, unk5: u32, unk6: u64, unk7: s32, unk8: *XImage, unk9: s32, unk10: s32) -> *XImage #foreign libX11;

/*
* X function declarations.
*/
XOpenDisplay :: (unk0: *u8) -> *Display #foreign libX11;

XrmInitialize :: () -> void #foreign libX11;

XFetchBytes :: (unk0: *Display, unk1: *s32) -> *u8 #foreign libX11;
XFetchBuffer :: (unk0: *Display, unk1: *s32, unk2: s32) -> *u8 #foreign libX11;
XGetAtomName :: (unk0: *Display, unk1: Atom) -> *u8 #foreign libX11;
XGetAtomNames :: (unk0: *Display, unk1: *Atom, unk2: s32, unk3: **u8) -> s32 #foreign libX11;
XGetDefault :: (unk0: *Display, unk1: *u8, unk2: *u8) -> *u8 #foreign libX11;
XDisplayName :: (unk0: *u8) -> *u8 #foreign libX11;
XKeysymToString :: (unk0: KeySym) -> *u8 #foreign libX11;

XSynchronize :: (unk0: *Display, unk1: s32) -> #type (a0: *Display) -> s32 #c_call #foreign libX11;
XSetAfterFunction :: (unk0: *Display, unk1: #type (a0: *Display) -> s32 #c_call) -> #type (a0: *Display) -> s32 #c_call #foreign libX11;
XInternAtom :: (unk0: *Display, unk1: *u8, unk2: s32) -> Atom #foreign libX11;
XInternAtoms :: (unk0: *Display, unk1: **u8, unk2: s32, unk3: s32, unk4: *Atom) -> s32 #foreign libX11;
XCopyColormapAndFree :: (unk0: *Display, unk1: Colormap) -> Colormap #foreign libX11;
XCreateColormap :: (unk0: *Display, unk1: Window, unk2: *Visual, unk3: s32) -> Colormap #foreign libX11;
XCreatePixmapCursor :: (unk0: *Display, unk1: Pixmap, unk2: Pixmap, unk3: *XColor, unk4: *XColor, unk5: u32, unk6: u32) -> Cursor #foreign libX11;
XCreateGlyphCursor :: (unk0: *Display, unk1: Font, unk2: Font, unk3: u32, unk4: u32, unk5: *XColor, unk6: *XColor) -> Cursor #foreign libX11;
XCreateFontCursor :: (unk0: *Display, unk1: u32) -> Cursor #foreign libX11;
XLoadFont :: (unk0: *Display, unk1: *u8) -> Font #foreign libX11;
XCreateGC :: (unk0: *Display, unk1: Drawable, unk2: u64, unk3: *XGCValues) -> GC #foreign libX11;
XGContextFromGC :: (unk0: GC) -> GContext #foreign libX11;
XFlushGC :: (unk0: *Display, unk1: GC) -> void #foreign libX11;
XCreatePixmap :: (unk0: *Display, unk1: Drawable, unk2: u32, unk3: u32, unk4: u32) -> Pixmap #foreign libX11;
XCreateBitmapFromData :: (unk0: *Display, unk1: Drawable, unk2: *u8, unk3: u32, unk4: u32) -> Pixmap #foreign libX11;
XCreatePixmapFromBitmapData :: (unk0: *Display, unk1: Drawable, unk2: *u8, unk3: u32, unk4: u32, unk5: u64, unk6: u64, unk7: u32) -> Pixmap #foreign libX11;
XCreateSimpleWindow :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32, unk4: u32, unk5: u32, unk6: u32, unk7: u64, unk8: u64) -> Window #foreign libX11;
XGetSelectionOwner :: (unk0: *Display, unk1: Atom) -> Window #foreign libX11;
XCreateWindow :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32, unk4: u32, unk5: u32, unk6: u32, unk7: s32, unk8: u32, unk9: *Visual, unk10: u64, unk11: *XSetWindowAttributes) -> Window #foreign libX11;
XListInstalledColormaps :: (unk0: *Display, unk1: Window, unk2: *s32) -> *Colormap #foreign libX11;
XListFonts :: (unk0: *Display, unk1: *u8, unk2: s32, unk3: *s32) -> **u8 #foreign libX11;
XListFontsWithInfo :: (unk0: *Display, unk1: *u8, unk2: s32, unk3: *s32, unk4: **XFontStruct) -> **u8 #foreign libX11;
XGetFontPath :: (unk0: *Display, unk1: *s32) -> **u8 #foreign libX11;
XListExtensions :: (unk0: *Display, unk1: *s32) -> **u8 #foreign libX11;
XListProperties :: (unk0: *Display, unk1: Window, unk2: *s32) -> *Atom #foreign libX11;
XListHosts :: (unk0: *Display, unk1: *s32, unk2: *s32) -> *XHostAddress #foreign libX11;
XKeycodeToKeysym :: (unk0: *Display, unk1: KeyCode, unk2: s32) -> KeySym #foreign libX11;
XLookupKeysym :: (unk0: *XKeyEvent, unk1: s32) -> KeySym #foreign libX11;
XGetKeyboardMapping :: (unk0: *Display, unk1: KeyCode, unk2: s32, unk3: *s32) -> *KeySym #foreign libX11;
XStringToKeysym :: (unk0: *u8) -> KeySym #foreign libX11;
XMaxRequestSize :: (unk0: *Display) -> s64 #foreign libX11;
XExtendedMaxRequestSize :: (unk0: *Display) -> s64 #foreign libX11;
XResourceManagerString :: (unk0: *Display) -> *u8 #foreign libX11;
XScreenResourceString :: (unk0: *Screen) -> *u8 #foreign libX11;
XDisplayMotionBufferSize :: (unk0: *Display) -> u64 #foreign libX11;
XVisualIDFromVisual :: (unk0: *Visual) -> VisualID #foreign libX11;

/* multithread routines */
XInitThreads :: () -> s32 #foreign libX11;

XFreeThreads :: () -> s32 #foreign libX11;

XLockDisplay :: (unk0: *Display) -> void #foreign libX11;

XUnlockDisplay :: (unk0: *Display) -> void #foreign libX11;

/* routines for dealing with extensions */
XInitExtension :: (unk0: *Display, unk1: *u8) -> *XExtCodes #foreign libX11;

XAddExtension :: (unk0: *Display) -> *XExtCodes #foreign libX11;
XFindOnExtensionList :: (unk0: **XExtData, unk1: s32) -> *XExtData #foreign libX11;
XEHeadOfExtensionList :: (unk0: XEDataObject) -> **XExtData #foreign libX11;

/* these are routines for which there are also macros */
XRootWindow :: (unk0: *Display, unk1: s32) -> Window #foreign libX11;
XDefaultRootWindow :: (unk0: *Display) -> Window #foreign libX11;
XRootWindowOfScreen :: (unk0: *Screen) -> Window #foreign libX11;
XDefaultVisual :: (unk0: *Display, unk1: s32) -> *Visual #foreign libX11;
XDefaultVisualOfScreen :: (unk0: *Screen) -> *Visual #foreign libX11;
XDefaultGC :: (unk0: *Display, unk1: s32) -> GC #foreign libX11;
XDefaultGCOfScreen :: (unk0: *Screen) -> GC #foreign libX11;
XBlackPixel :: (unk0: *Display, unk1: s32) -> u64 #foreign libX11;
XWhitePixel :: (unk0: *Display, unk1: s32) -> u64 #foreign libX11;
XAllPlanes :: () -> u64 #foreign libX11;
XBlackPixelOfScreen :: (unk0: *Screen) -> u64 #foreign libX11;
XWhitePixelOfScreen :: (unk0: *Screen) -> u64 #foreign libX11;
XNextRequest :: (unk0: *Display) -> u64 #foreign libX11;
XLastKnownRequestProcessed :: (unk0: *Display) -> u64 #foreign libX11;
XServerVendor :: (unk0: *Display) -> *u8 #foreign libX11;
XDisplayString :: (unk0: *Display) -> *u8 #foreign libX11;
XDefaultColormap :: (unk0: *Display, unk1: s32) -> Colormap #foreign libX11;
XDefaultColormapOfScreen :: (unk0: *Screen) -> Colormap #foreign libX11;
XDisplayOfScreen :: (unk0: *Screen) -> *Display #foreign libX11;
XScreenOfDisplay :: (unk0: *Display, unk1: s32) -> *Screen #foreign libX11;
XDefaultScreenOfDisplay :: (unk0: *Display) -> *Screen #foreign libX11;
XEventMaskOfScreen :: (unk0: *Screen) -> s64 #foreign libX11;

XScreenNumberOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XErrorHandler :: #type (a0: *Display, a1: *XErrorEvent) -> s32 #c_call;

XSetErrorHandler :: (unk0: XErrorHandler) -> XErrorHandler #foreign libX11;

XIOErrorHandler :: #type (a0: *Display) -> s32 #c_call;

XSetIOErrorHandler :: (unk0: XIOErrorHandler) -> XIOErrorHandler #foreign libX11;

XIOErrorExitHandler :: #type (a0: *Display, a1: *void) -> void #c_call;

XSetIOErrorExitHandler :: (unk0: *Display, unk1: XIOErrorExitHandler, unk2: *void) -> void #foreign libX11;

XListPixmapFormats :: (unk0: *Display, unk1: *s32) -> *XPixmapFormatValues #foreign libX11;
XListDepths :: (unk0: *Display, unk1: s32, unk2: *s32) -> *s32 #foreign libX11;

/* ICCCM routines for things that don't require special include files; */
/* other declarations are given in Xutil.h                             */
XReconfigureWMWindow :: (unk0: *Display, unk1: Window, unk2: s32, unk3: u32, unk4: *XWindowChanges) -> s32 #foreign libX11;

XGetWMProtocols :: (unk0: *Display, unk1: Window, unk2: **Atom, unk3: *s32) -> s32 #foreign libX11;
XSetWMProtocols :: (unk0: *Display, unk1: Window, unk2: *Atom, unk3: s32) -> s32 #foreign libX11;
XIconifyWindow :: (unk0: *Display, unk1: Window, unk2: s32) -> s32 #foreign libX11;
XWithdrawWindow :: (unk0: *Display, unk1: Window, unk2: s32) -> s32 #foreign libX11;
XGetCommand :: (unk0: *Display, unk1: Window, unk2: ***u8, unk3: *s32) -> s32 #foreign libX11;
XGetWMColormapWindows :: (unk0: *Display, unk1: Window, unk2: **Window, unk3: *s32) -> s32 #foreign libX11;
XSetWMColormapWindows :: (unk0: *Display, unk1: Window, unk2: *Window, unk3: s32) -> s32 #foreign libX11;
XFreeStringList :: (unk0: **u8) -> void #foreign libX11;
XSetTransientForHint :: (unk0: *Display, unk1: Window, unk2: Window) -> s32 #foreign libX11;

/* The following are given in alphabetical order */
XActivateScreenSaver :: (unk0: *Display) -> s32 #foreign libX11;

XAddHost :: (unk0: *Display, unk1: *XHostAddress) -> s32 #foreign libX11;

XAddHosts :: (unk0: *Display, unk1: *XHostAddress, unk2: s32) -> s32 #foreign libX11;

XAddToExtensionList :: (unk0: **_XExtData, unk1: *XExtData) -> s32 #foreign libX11;

XAddToSaveSet :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XAllocColor :: (unk0: *Display, unk1: Colormap, unk2: *XColor) -> s32 #foreign libX11;

XAllocColorCells :: (unk0: *Display, unk1: Colormap, unk2: s32, unk3: *u64, unk4: u32, unk5: *u64, unk6: u32) -> s32 #foreign libX11;

XAllocColorPlanes :: (unk0: *Display, unk1: Colormap, unk2: s32, unk3: *u64, unk4: s32, unk5: s32, unk6: s32, unk7: s32, unk8: *u64, unk9: *u64, unk10: *u64) -> s32 #foreign libX11;

XAllocNamedColor :: (unk0: *Display, unk1: Colormap, unk2: *u8, unk3: *XColor, unk4: *XColor) -> s32 #foreign libX11;

XAllowEvents :: (unk0: *Display, unk1: s32, unk2: Time) -> s32 #foreign libX11;

XAutoRepeatOff :: (unk0: *Display) -> s32 #foreign libX11;

XAutoRepeatOn :: (unk0: *Display) -> s32 #foreign libX11;

XBell :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XBitmapBitOrder :: (unk0: *Display) -> s32 #foreign libX11;

XBitmapPad :: (unk0: *Display) -> s32 #foreign libX11;

XBitmapUnit :: (unk0: *Display) -> s32 #foreign libX11;

XCellsOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XChangeActivePointerGrab :: (unk0: *Display, unk1: u32, unk2: Cursor, unk3: Time) -> s32 #foreign libX11;

XChangeGC :: (unk0: *Display, unk1: GC, unk2: u64, unk3: *XGCValues) -> s32 #foreign libX11;

XChangeKeyboardControl :: (unk0: *Display, unk1: u64, unk2: *XKeyboardControl) -> s32 #foreign libX11;

XChangeKeyboardMapping :: (unk0: *Display, unk1: s32, unk2: s32, unk3: *KeySym, unk4: s32) -> s32 #foreign libX11;

XChangePointerControl :: (unk0: *Display, unk1: s32, unk2: s32, unk3: s32, unk4: s32, unk5: s32) -> s32 #foreign libX11;

XChangeProperty :: (unk0: *Display, unk1: Window, unk2: Atom, unk3: Atom, unk4: s32, unk5: s32, unk6: *u8, unk7: s32) -> s32 #foreign libX11;

XChangeSaveSet :: (unk0: *Display, unk1: Window, unk2: s32) -> s32 #foreign libX11;

XChangeWindowAttributes :: (unk0: *Display, unk1: Window, unk2: u64, unk3: *XSetWindowAttributes) -> s32 #foreign libX11;

XCheckIfEvent :: (unk0: *Display, unk1: *XEvent, unk2: #type (a0: *Display, a1: *XEvent, a2: XPointer) -> s32 #c_call, unk3: XPointer) -> s32 #foreign libX11;

XCheckMaskEvent :: (unk0: *Display, unk1: s64, unk2: *XEvent) -> s32 #foreign libX11;

XCheckTypedEvent :: (unk0: *Display, unk1: s32, unk2: *XEvent) -> s32 #foreign libX11;

XCheckTypedWindowEvent :: (unk0: *Display, unk1: Window, unk2: s32, unk3: *XEvent) -> s32 #foreign libX11;

XCheckWindowEvent :: (unk0: *Display, unk1: Window, unk2: s64, unk3: *XEvent) -> s32 #foreign libX11;

XCirculateSubwindows :: (unk0: *Display, unk1: Window, unk2: s32) -> s32 #foreign libX11;

XCirculateSubwindowsDown :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XCirculateSubwindowsUp :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XClearArea :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32, unk4: u32, unk5: u32, unk6: s32) -> s32 #foreign libX11;

XClearWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XCloseDisplay :: (unk0: *Display) -> s32 #foreign libX11;

XConfigureWindow :: (unk0: *Display, unk1: Window, unk2: u32, unk3: *XWindowChanges) -> s32 #foreign libX11;

XConnectionNumber :: (unk0: *Display) -> s32 #foreign libX11;

XConvertSelection :: (unk0: *Display, unk1: Atom, unk2: Atom, unk3: Atom, unk4: Window, unk5: Time) -> s32 #foreign libX11;

XCopyArea :: (unk0: *Display, unk1: Drawable, unk2: Drawable, unk3: GC, unk4: s32, unk5: s32, unk6: u32, unk7: u32, unk8: s32, unk9: s32) -> s32 #foreign libX11;

XCopyGC :: (unk0: *Display, unk1: GC, unk2: u64, unk3: GC) -> s32 #foreign libX11;

XCopyPlane :: (unk0: *Display, unk1: Drawable, unk2: Drawable, unk3: GC, unk4: s32, unk5: s32, unk6: u32, unk7: u32, unk8: s32, unk9: s32, unk10: u64) -> s32 #foreign libX11;

XDefaultDepth :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDefaultDepthOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XDefaultScreen :: (unk0: *Display) -> s32 #foreign libX11;

XDefineCursor :: (unk0: *Display, unk1: Window, unk2: Cursor) -> s32 #foreign libX11;

XDeleteProperty :: (unk0: *Display, unk1: Window, unk2: Atom) -> s32 #foreign libX11;

XDestroyWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XDestroySubwindows :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XDoesBackingStore :: (unk0: *Screen) -> s32 #foreign libX11;

XDoesSaveUnders :: (unk0: *Screen) -> s32 #foreign libX11;

XDisableAccessControl :: (unk0: *Display) -> s32 #foreign libX11;

XDisplayCells :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDisplayHeight :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDisplayHeightMM :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDisplayKeycodes :: (unk0: *Display, unk1: *s32, unk2: *s32) -> s32 #foreign libX11;

XDisplayPlanes :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDisplayWidth :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDisplayWidthMM :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XDrawArc :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: u32, unk6: u32, unk7: s32, unk8: s32) -> s32 #foreign libX11;

XDrawArcs :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XArc, unk4: s32) -> s32 #foreign libX11;

XDrawImageString :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *u8, unk6: s32) -> s32 #foreign libX11;

XDrawImageString16 :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XChar2b, unk6: s32) -> s32 #foreign libX11;

XDrawLine :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: s32, unk6: s32) -> s32 #foreign libX11;

XDrawLines :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XPoint, unk4: s32, unk5: s32) -> s32 #foreign libX11;

XDrawPoint :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32) -> s32 #foreign libX11;

XDrawPoints :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XPoint, unk4: s32, unk5: s32) -> s32 #foreign libX11;

XDrawRectangle :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: u32, unk6: u32) -> s32 #foreign libX11;

XDrawRectangles :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XRectangle, unk4: s32) -> s32 #foreign libX11;

XDrawSegments :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XSegment, unk4: s32) -> s32 #foreign libX11;

XDrawString :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *u8, unk6: s32) -> s32 #foreign libX11;

XDrawString16 :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XChar2b, unk6: s32) -> s32 #foreign libX11;

XDrawText :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XTextItem, unk6: s32) -> s32 #foreign libX11;

XDrawText16 :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XTextItem16, unk6: s32) -> s32 #foreign libX11;

XEnableAccessControl :: (unk0: *Display) -> s32 #foreign libX11;

XEventsQueued :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XFetchName :: (unk0: *Display, unk1: Window, unk2: **u8) -> s32 #foreign libX11;

XFillArc :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: u32, unk6: u32, unk7: s32, unk8: s32) -> s32 #foreign libX11;

XFillArcs :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XArc, unk4: s32) -> s32 #foreign libX11;

XFillPolygon :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XPoint, unk4: s32, unk5: s32, unk6: s32) -> s32 #foreign libX11;

XFillRectangle :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: u32, unk6: u32) -> s32 #foreign libX11;

XFillRectangles :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XRectangle, unk4: s32) -> s32 #foreign libX11;

XFlush :: (unk0: *Display) -> s32 #foreign libX11;

XForceScreenSaver :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XFree :: (unk0: *void) -> s32 #foreign libX11;

XFreeColormap :: (unk0: *Display, unk1: Colormap) -> s32 #foreign libX11;

XFreeColors :: (unk0: *Display, unk1: Colormap, unk2: *u64, unk3: s32, unk4: u64) -> s32 #foreign libX11;

XFreeCursor :: (unk0: *Display, unk1: Cursor) -> s32 #foreign libX11;

XFreeExtensionList :: (unk0: **u8) -> s32 #foreign libX11;

XFreeFont :: (unk0: *Display, unk1: *XFontStruct) -> s32 #foreign libX11;

XFreeFontInfo :: (unk0: **u8, unk1: *XFontStruct, unk2: s32) -> s32 #foreign libX11;

XFreeFontNames :: (unk0: **u8) -> s32 #foreign libX11;

XFreeFontPath :: (unk0: **u8) -> s32 #foreign libX11;

XFreeGC :: (unk0: *Display, gc: GC) -> s32 #foreign libX11;

XFreeModifiermap :: (unk0: *XModifierKeymap) -> s32 #foreign libX11;

XFreePixmap :: (unk0: *Display, unk1: Pixmap) -> s32 #foreign libX11;

XGeometry :: (unk0: *Display, unk1: s32, unk2: *u8, unk3: *u8, unk4: u32, unk5: u32, unk6: u32, unk7: s32, unk8: s32, unk9: *s32, unk10: *s32, unk11: *s32, unk12: *s32) -> s32 #foreign libX11;

XGetErrorDatabaseText :: (unk0: *Display, unk1: *u8, unk2: *u8, unk3: *u8, unk4: *u8, unk5: s32) -> s32 #foreign libX11;

XGetErrorText :: (unk0: *Display, unk1: s32, unk2: *u8, unk3: s32) -> s32 #foreign libX11;

XGetFontProperty :: (unk0: *XFontStruct, unk1: Atom, unk2: *u64) -> s32 #foreign libX11;

XGetGCValues :: (unk0: *Display, unk1: GC, unk2: u64, unk3: *XGCValues) -> s32 #foreign libX11;

XGetGeometry :: (unk0: *Display, unk1: Drawable, unk2: *Window, unk3: *s32, unk4: *s32, unk5: *u32, unk6: *u32, unk7: *u32, unk8: *u32) -> s32 #foreign libX11;

XGetIconName :: (unk0: *Display, unk1: Window, unk2: **u8) -> s32 #foreign libX11;

XGetInputFocus :: (unk0: *Display, unk1: *Window, unk2: *s32) -> s32 #foreign libX11;

XGetKeyboardControl :: (unk0: *Display, unk1: *XKeyboardState) -> s32 #foreign libX11;

XGetPointerControl :: (unk0: *Display, unk1: *s32, unk2: *s32, unk3: *s32) -> s32 #foreign libX11;

XGetPointerMapping :: (unk0: *Display, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XGetScreenSaver :: (unk0: *Display, unk1: *s32, unk2: *s32, unk3: *s32, unk4: *s32) -> s32 #foreign libX11;

XGetTransientForHint :: (unk0: *Display, unk1: Window, unk2: *Window) -> s32 #foreign libX11;

XGetWindowProperty :: (unk0: *Display, unk1: Window, unk2: Atom, unk3: s64, unk4: s64, unk5: s32, unk6: Atom, unk7: *Atom, unk8: *s32, unk9: *u64, unk10: *u64, unk11: **u8) -> s32 #foreign libX11;

XGetWindowAttributes :: (unk0: *Display, unk1: Window, unk2: *XWindowAttributes) -> s32 #foreign libX11;

XGrabButton :: (unk0: *Display, unk1: u32, unk2: u32, unk3: Window, unk4: s32, unk5: u32, unk6: s32, unk7: s32, unk8: Window, unk9: Cursor) -> s32 #foreign libX11;

XGrabKey :: (unk0: *Display, unk1: s32, unk2: u32, unk3: Window, unk4: s32, unk5: s32, unk6: s32) -> s32 #foreign libX11;

XGrabKeyboard :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32, unk4: s32, unk5: Time) -> s32 #foreign libX11;

XGrabPointer :: (unk0: *Display, unk1: Window, unk2: s32, unk3: u32, unk4: s32, unk5: s32, unk6: Window, unk7: Cursor, unk8: Time) -> s32 #foreign libX11;

XGrabServer :: (unk0: *Display) -> s32 #foreign libX11;

XHeightMMOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XHeightOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XIfEvent :: (unk0: *Display, unk1: *XEvent, unk2: #type (a0: *Display, a1: *XEvent, a2: XPointer) -> s32 #c_call, unk3: XPointer) -> s32 #foreign libX11;

XImageByteOrder :: (unk0: *Display) -> s32 #foreign libX11;

XInstallColormap :: (unk0: *Display, unk1: Colormap) -> s32 #foreign libX11;

XKeysymToKeycode :: (unk0: *Display, unk1: KeySym) -> KeyCode #foreign libX11;

XKillClient :: (unk0: *Display, unk1: XID) -> s32 #foreign libX11;

XLookupColor :: (unk0: *Display, unk1: Colormap, unk2: *u8, unk3: *XColor, unk4: *XColor) -> s32 #foreign libX11;

XLowerWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XMapRaised :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XMapSubwindows :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XMapWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XMaskEvent :: (unk0: *Display, unk1: s64, unk2: *XEvent) -> s32 #foreign libX11;

XMaxCmapsOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XMinCmapsOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XMoveResizeWindow :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32, unk4: u32, unk5: u32) -> s32 #foreign libX11;

XMoveWindow :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s32) -> s32 #foreign libX11;

XNextEvent :: (unk0: *Display, unk1: *XEvent) -> s32 #foreign libX11;

XNoOp :: (unk0: *Display) -> s32 #foreign libX11;

XParseColor :: (unk0: *Display, unk1: Colormap, unk2: *u8, unk3: *XColor) -> s32 #foreign libX11;

XParseGeometry :: (unk0: *u8, unk1: *s32, unk2: *s32, unk3: *u32, unk4: *u32) -> s32 #foreign libX11;

XPeekEvent :: (unk0: *Display, unk1: *XEvent) -> s32 #foreign libX11;

XPeekIfEvent :: (unk0: *Display, unk1: *XEvent, unk2: #type (a0: *Display, a1: *XEvent, a2: XPointer) -> s32 #c_call, unk3: XPointer) -> s32 #foreign libX11;

XPending :: (unk0: *Display) -> s32 #foreign libX11;

XPlanesOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XProtocolRevision :: (unk0: *Display) -> s32 #foreign libX11;

XProtocolVersion :: (unk0: *Display) -> s32 #foreign libX11;

XPutBackEvent :: (unk0: *Display, unk1: *XEvent) -> s32 #foreign libX11;

XPutImage :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: *XImage, unk4: s32, unk5: s32, unk6: s32, unk7: s32, unk8: u32, unk9: u32) -> s32 #foreign libX11;

XQLength :: (unk0: *Display) -> s32 #foreign libX11;

XQueryBestCursor :: (unk0: *Display, unk1: Drawable, unk2: u32, unk3: u32, unk4: *u32, unk5: *u32) -> s32 #foreign libX11;

XQueryBestSize :: (unk0: *Display, unk1: s32, unk2: Drawable, unk3: u32, unk4: u32, unk5: *u32, unk6: *u32) -> s32 #foreign libX11;

XQueryBestStipple :: (unk0: *Display, unk1: Drawable, unk2: u32, unk3: u32, unk4: *u32, unk5: *u32) -> s32 #foreign libX11;

XQueryBestTile :: (unk0: *Display, unk1: Drawable, unk2: u32, unk3: u32, unk4: *u32, unk5: *u32) -> s32 #foreign libX11;

XQueryColor :: (unk0: *Display, unk1: Colormap, unk2: *XColor) -> s32 #foreign libX11;

XQueryColors :: (unk0: *Display, unk1: Colormap, unk2: *XColor, unk3: s32) -> s32 #foreign libX11;

XQueryExtension :: (unk0: *Display, unk1: *u8, unk2: *s32, unk3: *s32, unk4: *s32) -> s32 #foreign libX11;

XQueryKeymap :: (unk0: *Display, unk1: *[32] u8) -> s32 #foreign libX11;

XQueryPointer :: (unk0: *Display, unk1: Window, unk2: *Window, unk3: *Window, unk4: *s32, unk5: *s32, unk6: *s32, unk7: *s32, unk8: *u32) -> s32 #foreign libX11;

XQueryTextExtents :: (unk0: *Display, unk1: XID, unk2: *u8, unk3: s32, unk4: *s32, unk5: *s32, unk6: *s32, unk7: *XCharStruct) -> s32 #foreign libX11;

XQueryTextExtents16 :: (unk0: *Display, unk1: XID, unk2: *XChar2b, unk3: s32, unk4: *s32, unk5: *s32, unk6: *s32, unk7: *XCharStruct) -> s32 #foreign libX11;

XQueryTree :: (unk0: *Display, unk1: Window, unk2: *Window, unk3: *Window, unk4: **Window, unk5: *u32) -> s32 #foreign libX11;

XRaiseWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XReadBitmapFile :: (unk0: *Display, unk1: Drawable, unk2: *u8, unk3: *u32, unk4: *u32, unk5: *Pixmap, unk6: *s32, unk7: *s32) -> s32 #foreign libX11;

XReadBitmapFileData :: (unk0: *u8, unk1: *u32, unk2: *u32, unk3: **u8, unk4: *s32, unk5: *s32) -> s32 #foreign libX11;

XRebindKeysym :: (unk0: *Display, unk1: KeySym, unk2: *KeySym, unk3: s32, unk4: *u8, unk5: s32) -> s32 #foreign libX11;

XRecolorCursor :: (unk0: *Display, unk1: Cursor, unk2: *XColor, unk3: *XColor) -> s32 #foreign libX11;

XRefreshKeyboardMapping :: (unk0: *XMappingEvent) -> s32 #foreign libX11;

XRemoveFromSaveSet :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XRemoveHost :: (unk0: *Display, unk1: *XHostAddress) -> s32 #foreign libX11;

XRemoveHosts :: (unk0: *Display, unk1: *XHostAddress, unk2: s32) -> s32 #foreign libX11;

XReparentWindow :: (unk0: *Display, unk1: Window, unk2: Window, unk3: s32, unk4: s32) -> s32 #foreign libX11;

XResetScreenSaver :: (unk0: *Display) -> s32 #foreign libX11;

XResizeWindow :: (unk0: *Display, unk1: Window, unk2: u32, unk3: u32) -> s32 #foreign libX11;

XRestackWindows :: (unk0: *Display, unk1: *Window, unk2: s32) -> s32 #foreign libX11;

XRotateBuffers :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XRotateWindowProperties :: (unk0: *Display, unk1: Window, unk2: *Atom, unk3: s32, unk4: s32) -> s32 #foreign libX11;

XScreenCount :: (unk0: *Display) -> s32 #foreign libX11;

XSelectInput :: (unk0: *Display, unk1: Window, unk2: s64) -> s32 #foreign libX11;

XSendEvent :: (unk0: *Display, unk1: Window, unk2: s32, unk3: s64, unk4: *XEvent) -> s32 #foreign libX11;

XSetAccessControl :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XSetArcMode :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetBackground :: (unk0: *Display, unk1: GC, unk2: u64) -> s32 #foreign libX11;

XSetClipMask :: (unk0: *Display, unk1: GC, unk2: Pixmap) -> s32 #foreign libX11;

XSetClipOrigin :: (unk0: *Display, unk1: GC, unk2: s32, unk3: s32) -> s32 #foreign libX11;

XSetClipRectangles :: (unk0: *Display, unk1: GC, unk2: s32, unk3: s32, unk4: *XRectangle, unk5: s32, unk6: s32) -> s32 #foreign libX11;

XSetCloseDownMode :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XSetCommand :: (unk0: *Display, unk1: Window, unk2: **u8, unk3: s32) -> s32 #foreign libX11;

XSetDashes :: (unk0: *Display, unk1: GC, unk2: s32, unk3: *u8, unk4: s32) -> s32 #foreign libX11;

XSetFillRule :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetFillStyle :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetFont :: (unk0: *Display, unk1: GC, unk2: Font) -> s32 #foreign libX11;

XSetFontPath :: (unk0: *Display, unk1: **u8, unk2: s32) -> s32 #foreign libX11;

XSetForeground :: (unk0: *Display, unk1: GC, unk2: u64) -> s32 #foreign libX11;

XSetFunction :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetGraphicsExposures :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetIconName :: (unk0: *Display, unk1: Window, unk2: *u8) -> s32 #foreign libX11;

XSetInputFocus :: (unk0: *Display, unk1: Window, unk2: s32, unk3: Time) -> s32 #foreign libX11;

XSetLineAttributes :: (unk0: *Display, unk1: GC, unk2: u32, unk3: s32, unk4: s32, unk5: s32) -> s32 #foreign libX11;

XSetModifierMapping :: (unk0: *Display, unk1: *XModifierKeymap) -> s32 #foreign libX11;

XSetPlaneMask :: (unk0: *Display, unk1: GC, unk2: u64) -> s32 #foreign libX11;

XSetPointerMapping :: (unk0: *Display, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XSetScreenSaver :: (unk0: *Display, unk1: s32, unk2: s32, unk3: s32, unk4: s32) -> s32 #foreign libX11;

XSetSelectionOwner :: (unk0: *Display, unk1: Atom, unk2: Window, unk3: Time) -> s32 #foreign libX11;

XSetState :: (unk0: *Display, unk1: GC, unk2: u64, unk3: u64, unk4: s32, unk5: u64) -> s32 #foreign libX11;

XSetStipple :: (unk0: *Display, unk1: GC, unk2: Pixmap) -> s32 #foreign libX11;

XSetSubwindowMode :: (unk0: *Display, unk1: GC, unk2: s32) -> s32 #foreign libX11;

XSetTSOrigin :: (unk0: *Display, unk1: GC, unk2: s32, unk3: s32) -> s32 #foreign libX11;

XSetTile :: (unk0: *Display, unk1: GC, unk2: Pixmap) -> s32 #foreign libX11;

XSetWindowBackground :: (unk0: *Display, unk1: Window, unk2: u64) -> s32 #foreign libX11;

XSetWindowBackgroundPixmap :: (unk0: *Display, unk1: Window, unk2: Pixmap) -> s32 #foreign libX11;

XSetWindowBorder :: (unk0: *Display, unk1: Window, unk2: u64) -> s32 #foreign libX11;

XSetWindowBorderPixmap :: (unk0: *Display, unk1: Window, unk2: Pixmap) -> s32 #foreign libX11;

XSetWindowBorderWidth :: (unk0: *Display, unk1: Window, unk2: u32) -> s32 #foreign libX11;

XSetWindowColormap :: (unk0: *Display, unk1: Window, unk2: Colormap) -> s32 #foreign libX11;

XStoreBuffer :: (unk0: *Display, unk1: *u8, unk2: s32, unk3: s32) -> s32 #foreign libX11;

XStoreBytes :: (unk0: *Display, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XStoreColor :: (unk0: *Display, unk1: Colormap, unk2: *XColor) -> s32 #foreign libX11;

XStoreColors :: (unk0: *Display, unk1: Colormap, unk2: *XColor, unk3: s32) -> s32 #foreign libX11;

XStoreName :: (unk0: *Display, unk1: Window, unk2: *u8) -> s32 #foreign libX11;

XStoreNamedColor :: (unk0: *Display, unk1: Colormap, unk2: *u8, unk3: u64, unk4: s32) -> s32 #foreign libX11;

XSync :: (unk0: *Display, unk1: s32) -> s32 #foreign libX11;

XTextExtents :: (unk0: *XFontStruct, unk1: *u8, unk2: s32, unk3: *s32, unk4: *s32, unk5: *s32, unk6: *XCharStruct) -> s32 #foreign libX11;

XTextExtents16 :: (unk0: *XFontStruct, unk1: *XChar2b, unk2: s32, unk3: *s32, unk4: *s32, unk5: *s32, unk6: *XCharStruct) -> s32 #foreign libX11;

XTextWidth :: (unk0: *XFontStruct, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XTextWidth16 :: (unk0: *XFontStruct, unk1: *XChar2b, unk2: s32) -> s32 #foreign libX11;

XTranslateCoordinates :: (unk0: *Display, unk1: Window, unk2: Window, unk3: s32, unk4: s32, unk5: *s32, unk6: *s32, unk7: *Window) -> s32 #foreign libX11;

XUndefineCursor :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XUngrabButton :: (unk0: *Display, unk1: u32, unk2: u32, unk3: Window) -> s32 #foreign libX11;

XUngrabKey :: (unk0: *Display, unk1: s32, unk2: u32, unk3: Window) -> s32 #foreign libX11;

XUngrabKeyboard :: (unk0: *Display, unk1: Time) -> s32 #foreign libX11;

XUngrabPointer :: (unk0: *Display, unk1: Time) -> s32 #foreign libX11;

XUngrabServer :: (unk0: *Display) -> s32 #foreign libX11;

XUninstallColormap :: (unk0: *Display, unk1: Colormap) -> s32 #foreign libX11;

XUnloadFont :: (unk0: *Display, unk1: Font) -> s32 #foreign libX11;

XUnmapSubwindows :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XUnmapWindow :: (unk0: *Display, unk1: Window) -> s32 #foreign libX11;

XVendorRelease :: (unk0: *Display) -> s32 #foreign libX11;

XWarpPointer :: (unk0: *Display, unk1: Window, unk2: Window, unk3: s32, unk4: s32, unk5: u32, unk6: u32, unk7: s32, unk8: s32) -> s32 #foreign libX11;

XWidthMMOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XWidthOfScreen :: (unk0: *Screen) -> s32 #foreign libX11;

XWindowEvent :: (unk0: *Display, unk1: Window, unk2: s64, unk3: *XEvent) -> s32 #foreign libX11;

XWriteBitmapFile :: (unk0: *Display, unk1: *u8, unk2: Pixmap, unk3: u32, unk4: u32, unk5: s32, unk6: s32) -> s32 #foreign libX11;

XSupportsLocale :: () -> s32 #foreign libX11;

XSetLocaleModifiers :: (unk0: *u8) -> *u8 #foreign libX11;

XOpenOM :: (unk0: *Display, unk1: *_XrmHashBucketRec, unk2: *u8, unk3: *u8) -> XOM #foreign libX11;

XCloseOM :: (unk0: XOM) -> s32 #foreign libX11;

XSetOMValues :: (unk0: XOM, __args: ..Any) -> *u8 #foreign libX11;

XGetOMValues :: (unk0: XOM, __args: ..Any) -> *u8 #foreign libX11;

XDisplayOfOM :: (unk0: XOM) -> *Display #foreign libX11;

XLocaleOfOM :: (unk0: XOM) -> *u8 #foreign libX11;

XCreateOC :: (unk0: XOM, __args: ..Any) -> XOC #foreign libX11;

XDestroyOC :: (unk0: XOC) -> void #foreign libX11;

XOMOfOC :: (unk0: XOC) -> XOM #foreign libX11;

XSetOCValues :: (unk0: XOC, __args: ..Any) -> *u8 #foreign libX11;

XGetOCValues :: (unk0: XOC, __args: ..Any) -> *u8 #foreign libX11;

XCreateFontSet :: (unk0: *Display, unk1: *u8, unk2: ***u8, unk3: *s32, unk4: **u8) -> XFontSet #foreign libX11;

XFreeFontSet :: (unk0: *Display, unk1: XFontSet) -> void #foreign libX11;

XFontsOfFontSet :: (unk0: XFontSet, unk1: ***XFontStruct, unk2: ***u8) -> s32 #foreign libX11;

XBaseFontNameListOfFontSet :: (unk0: XFontSet) -> *u8 #foreign libX11;

XLocaleOfFontSet :: (unk0: XFontSet) -> *u8 #foreign libX11;

XContextDependentDrawing :: (unk0: XFontSet) -> s32 #foreign libX11;

XDirectionalDependentDrawing :: (unk0: XFontSet) -> s32 #foreign libX11;

XContextualDrawing :: (unk0: XFontSet) -> s32 #foreign libX11;

XExtentsOfFontSet :: (unk0: XFontSet) -> *XFontSetExtents #foreign libX11;

XmbTextEscapement :: (unk0: XFontSet, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XwcTextEscapement :: (unk0: XFontSet, unk1: *wchar_t, unk2: s32) -> s32 #foreign libX11;

Xutf8TextEscapement :: (unk0: XFontSet, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

XmbTextExtents :: (unk0: XFontSet, unk1: *u8, unk2: s32, unk3: *XRectangle, unk4: *XRectangle) -> s32 #foreign libX11;

XwcTextExtents :: (unk0: XFontSet, unk1: *wchar_t, unk2: s32, unk3: *XRectangle, unk4: *XRectangle) -> s32 #foreign libX11;

Xutf8TextExtents :: (unk0: XFontSet, unk1: *u8, unk2: s32, unk3: *XRectangle, unk4: *XRectangle) -> s32 #foreign libX11;

XmbTextPerCharExtents :: (unk0: XFontSet, unk1: *u8, unk2: s32, unk3: *XRectangle, unk4: *XRectangle, unk5: s32, unk6: *s32, unk7: *XRectangle, unk8: *XRectangle) -> s32 #foreign libX11;

XwcTextPerCharExtents :: (unk0: XFontSet, unk1: *wchar_t, unk2: s32, unk3: *XRectangle, unk4: *XRectangle, unk5: s32, unk6: *s32, unk7: *XRectangle, unk8: *XRectangle) -> s32 #foreign libX11;

Xutf8TextPerCharExtents :: (unk0: XFontSet, unk1: *u8, unk2: s32, unk3: *XRectangle, unk4: *XRectangle, unk5: s32, unk6: *s32, unk7: *XRectangle, unk8: *XRectangle) -> s32 #foreign libX11;

XmbDrawText :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XmbTextItem, unk6: s32) -> void #foreign libX11;

XwcDrawText :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XwcTextItem, unk6: s32) -> void #foreign libX11;

Xutf8DrawText :: (unk0: *Display, unk1: Drawable, unk2: GC, unk3: s32, unk4: s32, unk5: *XmbTextItem, unk6: s32) -> void #foreign libX11;

XmbDrawString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *u8, unk7: s32) -> void #foreign libX11;

XwcDrawString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *wchar_t, unk7: s32) -> void #foreign libX11;

Xutf8DrawString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *u8, unk7: s32) -> void #foreign libX11;

XmbDrawImageString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *u8, unk7: s32) -> void #foreign libX11;

XwcDrawImageString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *wchar_t, unk7: s32) -> void #foreign libX11;

Xutf8DrawImageString :: (unk0: *Display, unk1: Drawable, unk2: XFontSet, unk3: GC, unk4: s32, unk5: s32, unk6: *u8, unk7: s32) -> void #foreign libX11;

XOpenIM :: (unk0: *Display, unk1: *_XrmHashBucketRec, unk2: *u8, unk3: *u8) -> XIM #foreign libX11;

XCloseIM :: (unk0: XIM) -> s32 #foreign libX11;

XGetIMValues :: (unk0: XIM, __args: ..Any) -> *u8 #foreign libX11;

XSetIMValues :: (unk0: XIM, __args: ..Any) -> *u8 #foreign libX11;

XDisplayOfIM :: (unk0: XIM) -> *Display #foreign libX11;

XLocaleOfIM :: (unk0: XIM) -> *u8 #foreign libX11;

XCreateIC :: (unk0: XIM, __args: ..Any) -> XIC #foreign libX11;

XDestroyIC :: (unk0: XIC) -> void #foreign libX11;

XSetICFocus :: (unk0: XIC) -> void #foreign libX11;

XUnsetICFocus :: (unk0: XIC) -> void #foreign libX11;

XwcResetIC :: (unk0: XIC) -> *wchar_t #foreign libX11;

XmbResetIC :: (unk0: XIC) -> *u8 #foreign libX11;

Xutf8ResetIC :: (unk0: XIC) -> *u8 #foreign libX11;

XSetICValues :: (unk0: XIC, __args: ..Any) -> *u8 #foreign libX11;

XGetICValues :: (unk0: XIC, __args: ..Any) -> *u8 #foreign libX11;

XIMOfIC :: (unk0: XIC) -> XIM #foreign libX11;

XFilterEvent :: (unk0: *XEvent, unk1: Window) -> s32 #foreign libX11;

XmbLookupString :: (unk0: XIC, unk1: *XKeyPressedEvent, unk2: *u8, unk3: s32, unk4: *KeySym, unk5: *s32) -> s32 #foreign libX11;

XwcLookupString :: (unk0: XIC, unk1: *XKeyPressedEvent, unk2: *wchar_t, unk3: s32, unk4: *KeySym, unk5: *s32) -> s32 #foreign libX11;

Xutf8LookupString :: (unk0: XIC, unk1: *XKeyPressedEvent, unk2: *u8, unk3: s32, unk4: *KeySym, unk5: *s32) -> s32 #foreign libX11;

XVaCreateNestedList :: (unk0: s32, __args: ..Any) -> XVaNestedList #foreign libX11;

/* internal connections for IMs */
XRegisterIMInstantiateCallback :: (unk0: *Display, unk1: *_XrmHashBucketRec, unk2: *u8, unk3: *u8, unk4: XIDProc, unk5: XPointer) -> s32 #foreign libX11;

XUnregisterIMInstantiateCallback :: (unk0: *Display, unk1: *_XrmHashBucketRec, unk2: *u8, unk3: *u8, unk4: XIDProc, unk5: XPointer) -> s32 #foreign libX11;

XConnectionWatchProc :: #type (a0: *Display, a1: XPointer, a2: s32, a3: s32, a4: *XPointer) -> void #c_call;

XInternalConnectionNumbers :: (unk0: *Display, unk1: **s32, unk2: *s32) -> s32 #foreign libX11;

XProcessInternalConnection :: (unk0: *Display, unk1: s32) -> void #foreign libX11;

XAddConnectionWatch :: (unk0: *Display, unk1: XConnectionWatchProc, unk2: XPointer) -> s32 #foreign libX11;

XRemoveConnectionWatch :: (unk0: *Display, unk1: XConnectionWatchProc, unk2: XPointer) -> void #foreign libX11;

XSetAuthorization :: (unk0: *u8, unk1: s32, unk2: *u8, unk3: s32) -> void #foreign libX11;

_Xmbtowc :: (unk0: *wchar_t, unk1: *u8, unk2: s32) -> s32 #foreign libX11;

_Xwctomb :: (unk0: *u8, unk1: wchar_t) -> s32 #foreign libX11;

XGetEventData :: (unk0: *Display, unk1: *XGenericEventCookie) -> s32 #foreign libX11;

XFreeEventData :: (unk0: *Display, unk1: *XGenericEventCookie) -> void #foreign libX11;

/*
* new version containing base_width, base_height, and win_gravity fields;
* used with WM_NORMAL_HINTS.
*/
XSizeHints :: struct {
    flags:       s64; /* marks which fields in this structure are defined */
    x:           s32; /* obsolete for new window mgrs, but clients */
    y:           s32;
    width:       s32; /* should set so old wm's don't mess up */
    height:      s32;
    min_width:   s32;
    min_height:  s32;
    max_width:   s32;
    max_height:  s32;
    width_inc:   s32;
    height_inc:  s32;
    min_aspect:  struct {
        x: s32; /* numerator */
        y: s32; /* denominator */
    };

    max_aspect:  struct {
        x: s32; /* numerator */
        y: s32; /* denominator */
    };

    base_width:  s32; /* added by ICCCM version 1 */
    base_height: s32;
    win_gravity: s32; /* added by ICCCM version 1 */
}

XWMHints :: struct {
    flags:         s64; /* marks which fields in this structure are defined */
    input:         s32; /* does this application rely on the window manager to
get keyboard input? */

    initial_state: s32; /* see below */
    icon_pixmap:   Pixmap; /* pixmap to be used as icon */
    icon_window:   Window; /* window to be used as icon */
    icon_x:        s32; /* initial position of icon */
    icon_y:        s32;
    icon_mask:     Pixmap; /* icon mask bitmap */
    window_group:  XID; /* id of related window group */
}

/*
* new structure for manipulating TEXT properties; used with WM_NAME,
* WM_ICON_NAME, WM_CLIENT_MACHINE, and WM_COMMAND.
*/
XTextProperty :: struct {
    value:    *u8; /* same as Property routines */
    encoding: Atom; /* prop type */
    format:   s32; /* prop data format: 8, 16, or 32 */
    nitems:   u64; /* number of data items in value */
}

XICCEncodingStyle :: enum u32 {
    XStringStyle       :: 0;
    XCompoundTextStyle :: 1;
    XTextStyle         :: 2;
    XStdICCTextStyle   :: 3;

    XUTF8StringStyle   :: 4;
}

XIconSize :: struct {
    min_width:  s32;
    min_height: s32;
    max_width:  s32;
    max_height: s32;
    width_inc:  s32;
    height_inc: s32;
}

XClassHint :: struct {
    res_name:  *u8;
    res_class: *u8;
}

/*
* Compose sequence status structure, used in calling XLookupString.
*/
_XComposeStatus :: struct {
    compose_ptr:   XPointer; /* state table pointer */
    chars_matched: s32; /* match state */
}

XComposeStatus :: _XComposeStatus;

_XRegion :: struct {}

/*
* opaque reference to Region data type
*/
Region :: *_XRegion;

/*
* Information used by the visual utility routines to find desired visual
* type from the many visuals a display may support.
*/
XVisualInfo :: struct {
    visual:        *Visual;
    visualid:      VisualID;
    screen:        s32;
    depth:         s32;

    class:         s32;

    red_mask:      u64;
    green_mask:    u64;
    blue_mask:     u64;
    colormap_size: s32;
    bits_per_rgb:  s32;
}

/*
* This defines a window manager property that clients may use to
* share standard color maps of type RGB_COLOR_MAP:
*/
XStandardColormap :: struct {
    colormap:   Colormap;
    red_max:    u64;
    red_mult:   u64;
    green_max:  u64;
    green_mult: u64;
    blue_max:   u64;
    blue_mult:  u64;
    base_pixel: u64;
    visualid:   VisualID; /* added by ICCCM version 1 */
    killid:     XID; /* added by ICCCM version 1 */
}

XContext :: s32;

/* The following declarations are alphabetized. */
XAllocClassHint :: () -> *XClassHint #foreign libX11;

XAllocIconSize :: () -> *XIconSize #foreign libX11;

XAllocSizeHints :: () -> *XSizeHints #foreign libX11;

XAllocStandardColormap :: () -> *XStandardColormap #foreign libX11;

XAllocWMHints :: () -> *XWMHints #foreign libX11;

XClipBox :: (unk0: Region, unk1: *XRectangle) -> s32 #foreign libX11;

XCreateRegion :: () -> Region #foreign libX11;

XDefaultString :: () -> *u8 #foreign libX11;

XDeleteContext :: (unk0: *Display, unk1: XID, unk2: XContext) -> s32 #foreign libX11;

XDestroyRegion :: (unk0: Region) -> s32 #foreign libX11;

XEmptyRegion :: (unk0: Region) -> s32 #foreign libX11;

XEqualRegion :: (unk0: Region, unk1: Region) -> s32 #foreign libX11;

XFindContext :: (unk0: *Display, unk1: XID, unk2: XContext, unk3: *XPointer) -> s32 #foreign libX11;

XGetClassHint :: (unk0: *Display, unk1: Window, unk2: *XClassHint) -> s32 #foreign libX11;

XGetIconSizes :: (unk0: *Display, unk1: Window, unk2: **XIconSize, unk3: *s32) -> s32 #foreign libX11;

XGetNormalHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints) -> s32 #foreign libX11;

XGetRGBColormaps :: (unk0: *Display, unk1: Window, unk2: **XStandardColormap, unk3: *s32, unk4: Atom) -> s32 #foreign libX11;

XGetSizeHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints, unk3: Atom) -> s32 #foreign libX11;

XGetStandardColormap :: (unk0: *Display, unk1: Window, unk2: *XStandardColormap, unk3: Atom) -> s32 #foreign libX11;

XGetTextProperty :: (unk0: *Display, unk1: Window, unk2: *XTextProperty, unk3: Atom) -> s32 #foreign libX11;

XGetVisualInfo :: (unk0: *Display, unk1: s64, unk2: *XVisualInfo, unk3: *s32) -> *XVisualInfo #foreign libX11;

XGetWMClientMachine :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> s32 #foreign libX11;

XGetWMHints :: (unk0: *Display, unk1: Window) -> *XWMHints #foreign libX11;

XGetWMIconName :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> s32 #foreign libX11;

XGetWMName :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> s32 #foreign libX11;

XGetWMNormalHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints, unk3: *s64) -> s32 #foreign libX11;

XGetWMSizeHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints, unk3: *s64, unk4: Atom) -> s32 #foreign libX11;

XGetZoomHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints) -> s32 #foreign libX11;

XIntersectRegion :: (unk0: Region, unk1: Region, unk2: Region) -> s32 #foreign libX11;

XConvertCase :: (unk0: KeySym, unk1: *KeySym, unk2: *KeySym) -> void #foreign libX11;

XLookupString :: (unk0: *XKeyEvent, unk1: *u8, unk2: s32, unk3: *KeySym, unk4: *XComposeStatus) -> s32 #foreign libX11;

XMatchVisualInfo :: (unk0: *Display, unk1: s32, unk2: s32, unk3: s32, unk4: *XVisualInfo) -> s32 #foreign libX11;

XOffsetRegion :: (unk0: Region, unk1: s32, unk2: s32) -> s32 #foreign libX11;

XPointInRegion :: (unk0: Region, unk1: s32, unk2: s32) -> s32 #foreign libX11;

XPolygonRegion :: (unk0: *XPoint, unk1: s32, unk2: s32) -> Region #foreign libX11;

XRectInRegion :: (unk0: Region, unk1: s32, unk2: s32, unk3: u32, unk4: u32) -> s32 #foreign libX11;

XSaveContext :: (unk0: *Display, unk1: XID, unk2: XContext, unk3: *u8) -> s32 #foreign libX11;

XSetClassHint :: (unk0: *Display, unk1: Window, unk2: *XClassHint) -> s32 #foreign libX11;

XSetIconSizes :: (unk0: *Display, unk1: Window, unk2: *XIconSize, unk3: s32) -> s32 #foreign libX11;

XSetNormalHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints) -> s32 #foreign libX11;

XSetRGBColormaps :: (unk0: *Display, unk1: Window, unk2: *XStandardColormap, unk3: s32, unk4: Atom) -> void #foreign libX11;

XSetSizeHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints, unk3: Atom) -> s32 #foreign libX11;

XSetStandardProperties :: (unk0: *Display, unk1: Window, unk2: *u8, unk3: *u8, unk4: Pixmap, unk5: **u8, unk6: s32, unk7: *XSizeHints) -> s32 #foreign libX11;

XSetTextProperty :: (unk0: *Display, unk1: Window, unk2: *XTextProperty, unk3: Atom) -> void #foreign libX11;

XSetWMClientMachine :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> void #foreign libX11;

XSetWMHints :: (unk0: *Display, unk1: Window, unk2: *XWMHints) -> s32 #foreign libX11;

XSetWMIconName :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> void #foreign libX11;

XSetWMName :: (unk0: *Display, unk1: Window, unk2: *XTextProperty) -> void #foreign libX11;

XSetWMNormalHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints) -> void #foreign libX11;

XSetWMProperties :: (unk0: *Display, unk1: Window, unk2: *XTextProperty, unk3: *XTextProperty, unk4: **u8, unk5: s32, unk6: *XSizeHints, unk7: *XWMHints, unk8: *XClassHint) -> void #foreign libX11;

XmbSetWMProperties :: (unk0: *Display, unk1: Window, unk2: *u8, unk3: *u8, unk4: **u8, unk5: s32, unk6: *XSizeHints, unk7: *XWMHints, unk8: *XClassHint) -> void #foreign libX11;

Xutf8SetWMProperties :: (unk0: *Display, unk1: Window, unk2: *u8, unk3: *u8, unk4: **u8, unk5: s32, unk6: *XSizeHints, unk7: *XWMHints, unk8: *XClassHint) -> void #foreign libX11;

XSetWMSizeHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints, unk3: Atom) -> void #foreign libX11;

XSetRegion :: (unk0: *Display, unk1: GC, unk2: Region) -> s32 #foreign libX11;

XSetStandardColormap :: (unk0: *Display, unk1: Window, unk2: *XStandardColormap, unk3: Atom) -> void #foreign libX11;

XSetZoomHints :: (unk0: *Display, unk1: Window, unk2: *XSizeHints) -> s32 #foreign libX11;

XShrinkRegion :: (unk0: Region, unk1: s32, unk2: s32) -> s32 #foreign libX11;

XStringListToTextProperty :: (unk0: **u8, unk1: s32, unk2: *XTextProperty) -> s32 #foreign libX11;

XSubtractRegion :: (unk0: Region, unk1: Region, unk2: Region) -> s32 #foreign libX11;

XmbTextListToTextProperty :: (display: *Display, list: **u8, count: s32, style: XICCEncodingStyle, text_prop_return: *XTextProperty) -> s32 #foreign libX11;

XwcTextListToTextProperty :: (display: *Display, list: **wchar_t, count: s32, style: XICCEncodingStyle, text_prop_return: *XTextProperty) -> s32 #foreign libX11;

Xutf8TextListToTextProperty :: (display: *Display, list: **u8, count: s32, style: XICCEncodingStyle, text_prop_return: *XTextProperty) -> s32 #foreign libX11;

XwcFreeStringList :: (list: **wchar_t) -> void #foreign libX11;

XTextPropertyToStringList :: (unk0: *XTextProperty, unk1: ***u8, unk2: *s32) -> s32 #foreign libX11;

XmbTextPropertyToTextList :: (display: *Display, text_prop: *XTextProperty, list_return: ***u8, count_return: *s32) -> s32 #foreign libX11;

XwcTextPropertyToTextList :: (display: *Display, text_prop: *XTextProperty, list_return: ***wchar_t, count_return: *s32) -> s32 #foreign libX11;

Xutf8TextPropertyToTextList :: (display: *Display, text_prop: *XTextProperty, list_return: ***u8, count_return: *s32) -> s32 #foreign libX11;

XUnionRectWithRegion :: (unk0: *XRectangle, unk1: Region, unk2: Region) -> s32 #foreign libX11;

XUnionRegion :: (unk0: Region, unk1: Region, unk2: Region) -> s32 #foreign libX11;

XWMGeometry :: (unk0: *Display, unk1: s32, unk2: *u8, unk3: *u8, unk4: u32, unk5: *XSizeHints, unk6: *s32, unk7: *s32, unk8: *s32, unk9: *s32, unk10: *s32) -> s32 #foreign libX11;

XXorRegion :: (unk0: Region, unk1: Region, unk2: Region) -> s32 #foreign libX11;

/****************************************************************
*
* Memory Management
*
****************************************************************/
Xpermalloc :: (unk0: u32) -> *u8 #foreign libX11;

/****************************************************************
*
* Quark Management
*
****************************************************************/
XrmQuark :: s32;
XrmQuarkList :: *s32;

XrmString :: *u8;

/* find quark for string, create new quark if none already exists */
XrmStringToQuark :: (unk0: *u8) -> XrmQuark #foreign libX11;

XrmPermStringToQuark :: (unk0: *u8) -> XrmQuark #foreign libX11;

/* find string for quark */
XrmQuarkToString :: (unk0: XrmQuark) -> XrmString #foreign libX11;

XrmUniqueQuark :: () -> XrmQuark #foreign libX11;

/****************************************************************
*
* Conversion of Strings to Lists
*
****************************************************************/
XrmBinding :: enum u32 {
    XrmBindTightly :: 0;
    XrmBindLoosely :: 1;
}

XrmBindingList :: *XrmBinding;

XrmStringToQuarkList :: (unk0: *u8, unk1: XrmQuarkList) -> void #foreign libX11;

XrmStringToBindingQuarkList :: (unk0: *u8, unk1: XrmBindingList, unk2: XrmQuarkList) -> void #foreign libX11;

/****************************************************************
*
* Name and Class lists.
*
****************************************************************/
XrmName :: XrmQuark;
XrmNameList :: XrmQuarkList;

XrmClass :: XrmQuark;
XrmClassList :: XrmQuarkList;

/****************************************************************
*
* Resource Representation Types and Values
*
****************************************************************/
XrmRepresentation :: XrmQuark;

XrmValue :: struct {
    size: u32;
    addr: XPointer;
}

XrmValuePtr :: *XrmValue;

/****************************************************************
*
* Resource Manager Functions
*
****************************************************************/
XrmHashBucket :: *_XrmHashBucketRec;
XrmHashTable :: *XrmHashBucket;
XrmSearchList :: [0] XrmHashTable;
XrmDatabase :: *_XrmHashBucketRec;

XrmDestroyDatabase :: (db: XrmDatabase) -> void #foreign libX11;

XrmQPutResource :: (unk0: *XrmDatabase, unk1: XrmBindingList, unk2: XrmQuarkList, unk3: XrmRepresentation, unk4: *XrmValue) -> void #foreign libX11;

XrmPutResource :: (unk0: *XrmDatabase, unk1: *u8, unk2: *u8, unk3: *XrmValue) -> void #foreign libX11;

XrmQPutStringResource :: (unk0: *XrmDatabase, unk1: XrmBindingList, unk2: XrmQuarkList, unk3: *u8) -> void #foreign libX11;

XrmPutStringResource :: (unk0: *XrmDatabase, unk1: *u8, unk2: *u8) -> void #foreign libX11;

XrmPutLineResource :: (unk0: *XrmDatabase, unk1: *u8) -> void #foreign libX11;

XrmQGetResource :: (unk0: XrmDatabase, unk1: XrmNameList, unk2: XrmClassList, unk3: *XrmRepresentation, unk4: *XrmValue) -> s32 #foreign libX11;

XrmGetResource :: (db: XrmDatabase, str_name: *u8, str_class: *u8, str_return_type: **u8, value: *XrmValue) -> s32 #foreign libX11;

XrmQGetSearchList :: (unk0: XrmDatabase, unk1: XrmNameList, unk2: XrmClassList, unk3: *XrmHashTable, unk4: s32) -> s32 #foreign libX11;

XrmQGetSearchResource :: (unk0: *XrmHashTable, unk1: XrmName, unk2: XrmClass, unk3: *XrmRepresentation, unk4: *XrmValue) -> s32 #foreign libX11;

XrmSetDatabase :: (unk0: *Display, unk1: XrmDatabase) -> void #foreign libX11;

XrmGetDatabase :: (unk0: *Display) -> XrmDatabase #foreign libX11;

XrmGetFileDatabase :: (unk0: *u8) -> XrmDatabase #foreign libX11;

XrmCombineFileDatabase :: (unk0: *u8, unk1: *XrmDatabase, unk2: s32) -> s32 #foreign libX11;

XrmGetStringDatabase :: (data: *u8) -> XrmDatabase #foreign libX11;

XrmPutFileDatabase :: (unk0: XrmDatabase, unk1: *u8) -> void #foreign libX11;

XrmMergeDatabases :: (unk0: XrmDatabase, unk1: *XrmDatabase) -> void #foreign libX11;

XrmCombineDatabase :: (unk0: XrmDatabase, unk1: *XrmDatabase, unk2: s32) -> void #foreign libX11;

XrmEnumerateDatabase :: (unk0: XrmDatabase, unk1: XrmNameList, unk2: XrmClassList, unk3: s32, unk4: #type (a0: *XrmDatabase, a1: XrmBindingList, a2: XrmQuarkList, a3: *XrmRepresentation, a4: *XrmValue, a5: XPointer) -> s32 #c_call, unk5: XPointer) -> s32 #foreign libX11;

XrmLocaleOfDatabase :: (unk0: XrmDatabase) -> *u8 #foreign libX11;

/****************************************************************
*
* Command line option mapping to resource entries
*
****************************************************************/
XrmOptionKind :: enum u32 {
    XrmoptionNoArg     :: 0;
    XrmoptionIsArg     :: 1;
    XrmoptionStickyArg :: 2;
    XrmoptionSepArg    :: 3;
    XrmoptionResArg    :: 4;
    XrmoptionSkipArg   :: 5;
    XrmoptionSkipLine  :: 6;
    XrmoptionSkipNArgs :: 7;
}

XrmOptionDescRec :: struct {
    option:    *u8; /* Option abbreviation in argv	    */
    specifier: *u8; /* Resource specifier		    */
    argKind:   XrmOptionKind; /* Which style of option it is	    */
    value:     XPointer; /* Value to provide if XrmoptionNoArg   */
}

XrmOptionDescList :: *XrmOptionDescRec;

XrmParseCommand :: (unk0: *XrmDatabase, unk1: XrmOptionDescList, unk2: s32, unk3: *u8, unk4: *s32, unk5: **u8) -> void #foreign libX11;

#scope_file

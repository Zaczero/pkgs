// Run only with the fresh inputs in check.sh. Each nonzero exit identifies a check.
#import "MacOS_Bundler";

main :: () -> s32 {
    EXE :: "payload 猫";
    NAME :: "Test & <猫>";
    // Expected failures must let #run continue to the next check.
    if !create_app_bundle(NAME, EXE, "image.png", "data files/", only_copy_subdirectories_and_files = true, write_plist = true) return 1;
    if try_create_app_bundle(NAME, EXE) return 2;
    if !create_app_bundle("Empty", EXE, "", "", true, true) return 3;
    if !create_app_bundle("Tree", EXE, resources_path = "data files", write_plist = false) return 4;
    if try_create_app_bundle("Link", EXE) return 5;
    if try_create_app_bundle("Bad", EXE, "not an image") return 6;
    if try_create_app_bundle("Missing", "absent") return 7;
    if try_create_app_bundle("Cycle", EXE, "", ".", true) return 8;
    if try_create_app_bundle("Unsafe", EXE, resources_path = "unsafe") return 9;
    if try_create_app_bundle("../outside", EXE) return 10;
    ICON :: "Test & <猫>.app/Contents/Resources/icon_data.icns";
    if try_create_app_bundle("Collision", EXE, ICON, "reserved", true) return 11;
    if !create_app_bundle("Nested", EXE, ICON, "reserved") return 12;
    return 0;
}

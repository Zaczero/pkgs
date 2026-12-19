#!/bin/sh
# macOS: sh check.sh /absolute/path/to/compiled-bundle-test
# Keep the isolated directory for inspection; never remove a caller's output.
set -eu
case $1 in /*) ;; *) exit 2 ;; esac
work=$(mktemp -d "${TMPDIR:-/tmp}/Bundle 猫.XXXXXX")
echo "Inspect: $work"
mkdir "$work/cwd"
cd "$work/cwd"
mkdir -p 'data files/child' unsafe reserved
printf keep >reserved/icon_data.icns
printf hello >'data files/child/猫.txt'
ln -s '../data files' unsafe/link
ln -s 'data files' Link.app
printf bad >'not an image'
printf 'int main(void) {return 0;}\n' >main.c
/usr/bin/clang main.c -o 'payload 猫'
printf '%s' 'iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAAALklEQVR4nO3OIQEAAAgDsEcgMs1PDMzE/DLbfoqAgICAgICAgICAgICAgMB34ADLzziXjMyxUAAAAABJRU5ErkJggg==' | /usr/bin/base64 -D >image.png
"$1"
name='Test & <猫>'
dir="$name.app/Contents"
"$dir/MacOS/$name"
/usr/bin/plutil -lint "$dir/Info.plist"
test "$(/usr/libexec/PlistBuddy -c 'Print :CFBundleExecutable' "$dir/Info.plist")" = "$name"
test "$(/usr/libexec/PlistBuddy -c 'Print :CFBundleIconFile' "$dir/Info.plist")" = icon_data.icns
/usr/bin/iconutil -c iconset -o verify.iconset "$dir/Resources/icon_data.icns"
test -s verify.iconset/icon_512x512@2x.png
cmp 'data files/child/猫.txt' "$dir/Resources/child/猫.txt"
cmp 'data files/child/猫.txt' 'Tree.app/Contents/Resources/data files/child/猫.txt'
test ! -e Tree.app/Contents/Info.plist
test -z "$(ls -A Empty.app/Contents/Resources)"
test "$(readlink Link.app)" = 'data files'
test ! -e 'data files/Contents'
test "$(cat reserved/icon_data.icns)" = keep
cmp reserved/icon_data.icns Nested.app/Contents/Resources/reserved/icon_data.icns
cmp "$dir/Resources/icon_data.icns" Nested.app/Contents/Resources/icon_data.icns
for path in Collision.app Bad.app Missing.app Cycle.app Unsafe.app .bundle.*; do
    test ! -e "$path" && test ! -L "$path" || exit 1
done

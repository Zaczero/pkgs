use super::*;
use crate::test_support::TestDirectory;

#[test]
fn pinned_root_and_inventory_survive_rename_and_keep_native_names() {
    let root = TestDirectory::new();
    let original = root.path("source");
    let moved = root.path("moved");
    std::fs::create_dir_all(original.join("nested")).unwrap();
    let native_name = OsString::from_wide(&[u16::from(b'x'), 0xD800]);
    let relative = Path::new("nested").join(native_name);
    std::fs::write(original.join(&relative), b"original bytes").unwrap();
    let source = SourceDirectory::open(&original).unwrap();
    std::fs::rename(&original, &moved).unwrap();
    std::fs::create_dir(&original).unwrap();
    assert_eq!(
        source.read_regular_file(&relative).unwrap(),
        b"original bytes"
    );
    assert_eq!(source.list_regular_files(Path::new("")).unwrap(), [
        relative.clone()
    ]);
    assert_eq!(source.list_regular_files(Path::new("")).unwrap(), [
        relative
    ]);
}

#[test]
fn readonly_copies_cleanup_but_replaced_objects_are_not_consumed() {
    let root = TestDirectory::new();
    let mut files = OwnedProviderFiles::create(&root.0).unwrap();
    let relative = Path::new("nested/input");
    files.capture_bytes(relative, b"captured").unwrap();
    assert!(
        std::fs::metadata(files.path(relative))
            .unwrap()
            .permissions()
            .readonly()
    );
    assert_eq!(files.read_regular_file(relative).unwrap(), b"captured");
    files.capture_bytes(relative, b"captured").unwrap();
    assert!(files.capture_bytes(relative, b"different bytes").is_err());
    let relocated = files.path(Path::new("relocated"));
    std::fs::rename(files.path(relative), &relocated).unwrap();
    std::fs::write(files.path(relative), b"replacement").unwrap();
    assert!(!files.cleanup().is_empty());
    assert_eq!(std::fs::read(files.path(relative)).unwrap(), b"replacement");
    std::fs::remove_file(files.path(relative)).unwrap();
    std::fs::rename(relocated, files.path(relative)).unwrap();
    assert!(files.cleanup().is_empty());
    assert!(!files.root().exists());
}

#[test]
fn input_stream_syntax_cannot_open_an_alternate_data_stream() {
    let root = TestDirectory::new();
    let source = SourceDirectory::open(&root.0).unwrap();
    assert!(
        source
            .read_regular_file(Path::new("stream:alternate"))
            .is_err()
    );
    let mut files = OwnedProviderFiles::create(&root.0).unwrap();
    assert!(
        files
            .capture_bytes(Path::new("stream:alternate"), b"unused")
            .is_err()
    );
    assert!(files.cleanup().is_empty());
}

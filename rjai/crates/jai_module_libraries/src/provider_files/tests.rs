use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::ProviderFailure;
use crate::test_support::TestDirectory;

struct WriterControl {
    events: Rc<RefCell<Vec<&'static str>>>,
    retired: bool,
}

impl WriterControl {
    fn close(mut self) -> rustix::io::Result<()> {
        self.events.borrow_mut().push("close");
        self.retired = true;
        Err(rustix::io::Errno::IO)
    }
}

impl Drop for WriterControl {
    fn drop(&mut self) {
        if !self.retired {
            self.events.borrow_mut().push("unchecked-drop-close");
        }
    }
}

#[test]
fn inventories_are_relative_to_the_requested_subtree() {
    let root = TestDirectory::new();
    root.file("payload/id/provider/include/nested/header.h");
    root.file("payload/id/provider/native/provider.a");
    let source = SourceDirectory::open(&root.0).unwrap();
    assert_eq!(
        source.list_regular_files(Path::new("payload/id")).unwrap(),
        [
            PathBuf::from("provider/include/nested/header.h"),
            PathBuf::from("provider/native/provider.a"),
        ]
    );
    assert_eq!(
        source
            .list_regular_files(Path::new("payload/id/provider/include"))
            .unwrap(),
        [PathBuf::from("nested/header.h")]
    );
    assert_eq!(source.list_regular_files(Path::new("")).unwrap(), [
        PathBuf::from("payload/id/provider/include/nested/header.h"),
        PathBuf::from("payload/id/provider/native/provider.a"),
    ]);
}

#[test]
fn source_reads_and_inventory_stay_with_the_pinned_root_after_rename() {
    let root = TestDirectory::new();
    std::fs::create_dir_all(root.path("source/nested")).unwrap();
    std::fs::write(root.path("source/root-input"), b"root").unwrap();
    std::fs::write(root.path("source/nested/input"), b"nested").unwrap();
    let source = SourceDirectory::open(&root.path("source")).unwrap();
    std::fs::rename(root.path("source"), root.path("moved")).unwrap();
    std::fs::create_dir(root.path("source")).unwrap();

    assert_eq!(
        source.read_regular_file(Path::new("root-input")).unwrap(),
        b"root"
    );
    assert_eq!(
        source.read_regular_file(Path::new("nested/input")).unwrap(),
        b"nested"
    );
    assert_eq!(source.list_regular_files(Path::new("")).unwrap(), [
        PathBuf::from("nested/input"),
        PathBuf::from("root-input")
    ]);
}

#[test]
fn close_failure_retains_materialization_cause_and_single_close() {
    let root = TestDirectory::new();
    let events = Rc::new(RefCell::new(Vec::new()));
    let path = root.path("input");
    let error = complete_provider_file(
        WriterControl {
            events: Rc::clone(&events),
            retired: false,
        },
        &path,
        |_writer| {
            events.borrow_mut().push("write-and-permissions");
            Ok(())
        },
        WriterControl::close,
    )
    .unwrap_err();
    let ProviderFailure::MaterializationIo {
        path: failure_path,
        source,
    } = error.cause.as_ref()
    else {
        panic!("expected close I/O failure, got {error:?}");
    };
    assert_eq!(failure_path, &path);
    assert_eq!(
        source.raw_os_error(),
        Some(rustix::io::Errno::IO.raw_os_error())
    );
    assert!(error.cleanup.is_empty());
    assert_eq!(*events.borrow(), ["write-and-permissions", "close"]);
}

#[test]
fn write_and_permission_failures_keep_close_then_unlink_secondary_errors() {
    for permission_failure in [false, true] {
        let root = TestDirectory::new();
        let mut files = OwnedProviderFiles::create(&root.0).unwrap();
        files
            .capture_bytes(Path::new("input"), b"captured")
            .unwrap();
        let events = Rc::new(RefCell::new(Vec::new()));
        let path = files.path(Path::new("input"));
        let error = complete_provider_file(
            WriterControl {
                events: Rc::clone(&events),
                retired: false,
            },
            &path,
            |_writer| {
                if permission_failure {
                    events.borrow_mut().push("permissions");
                    Err(descriptor_error(
                        &path,
                        "make provider input read-only",
                        rustix::io::Errno::PERM,
                    ))
                } else {
                    events.borrow_mut().push("write");
                    Err(ProviderError::materialization_io(
                        &path,
                        std::io::Error::from_raw_os_error(rustix::io::Errno::NOSPC.raw_os_error()),
                    ))
                }
            },
            WriterControl::close,
        )
        .unwrap_err();
        std::fs::remove_file(&path).unwrap();
        let error = error.with_cleanup(files.cleanup());
        match error.cause.as_ref() {
            ProviderFailure::DescriptorIo {
                path: failure_path,
                operation,
                raw_code,
                ..
            } if permission_failure => {
                assert_eq!(failure_path, &path);
                assert_eq!(*operation, "make provider input read-only");
                assert_eq!(*raw_code, rustix::io::Errno::PERM.raw_os_error());
            },
            ProviderFailure::MaterializationIo {
                path: failure_path,
                source,
            } if !permission_failure => {
                assert_eq!(failure_path, &path);
                assert_eq!(
                    source.raw_os_error(),
                    Some(rustix::io::Errno::NOSPC.raw_os_error())
                );
            },
            cause => panic!("primary failure changed: {cause:?}"),
        }
        assert_eq!(error.cleanup.len(), 2);
        assert_eq!(error.cleanup[0].path, path);
        assert_eq!(
            error.cleanup[0].raw_code,
            rustix::io::Errno::IO.raw_os_error()
        );
        assert!(
            error.cleanup[0]
                .message
                .contains("close private provider writer")
        );
        assert_eq!(error.cleanup[1].path, path);
        assert_eq!(
            error.cleanup[1].raw_code,
            rustix::io::Errno::NOENT.raw_os_error()
        );
        assert!(
            error.cleanup[1]
                .message
                .contains("unlink owned provider input")
        );
        assert_eq!(*events.borrow(), [
            if permission_failure {
                "permissions"
            } else {
                "write"
            },
            "close"
        ]);
        std::fs::write(&path, b"cleanup recovery").unwrap();
        assert!(files.cleanup().is_empty());
    }
}

#[test]
fn actual_capture_closes_writer_and_preserves_duplicate_and_collision_rules() {
    let root = TestDirectory::new();
    std::fs::write(root.0.join("input"), b"captured").unwrap();
    let source = SourceDirectory::open(&root.0).unwrap();
    let identity = FileIdentity {
        relative_path: PathBuf::from("input"),
        blake3: *blake3::hash(b"captured").as_bytes(),
    };
    let mut files = OwnedProviderFiles::create(&root.0).unwrap();
    let validated = files
        .capture_file(&source, &identity, |bytes| {
            assert_eq!(bytes, b"captured");
            Ok(17)
        })
        .unwrap();
    assert_eq!(validated, 17);
    assert_eq!(
        files.file_ids.get(Path::new("input")),
        Some(&identity.blake3)
    );
    let path = files.path(Path::new("input"));
    assert_eq!(std::fs::read(&path).unwrap(), b"captured");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o400
    );
    let created_files = files.created_files.clone();
    files
        .capture_bytes(Path::new("input"), b"captured")
        .unwrap();
    assert_eq!(files.created_files, created_files);
    assert_eq!(files.file_ids.len(), 1);
    let error = files
        .capture_bytes(Path::new("input"), b"different")
        .unwrap_err();
    let ProviderFailure::ContentMismatch {
        path: failure_path,
        expected,
        actual,
    } = *error.cause
    else {
        panic!("expected content collision");
    };
    assert_eq!(failure_path, path);
    assert_eq!(expected, identity.blake3);
    assert_eq!(actual, *blake3::hash(b"different").as_bytes());
    assert_eq!(std::fs::read(&path).unwrap(), b"captured");
    std::fs::remove_file(root.0.join("input")).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"captured");
    assert!(files.cleanup().is_empty());
}

#[test]
fn actual_materialization_refusal_does_not_publish_a_file_identity() {
    let root = TestDirectory::new();
    let mut files = OwnedProviderFiles::create(&root.0).unwrap();
    let path = files.path(Path::new("blocked"));
    std::fs::create_dir(&path).unwrap();
    let error = files
        .capture_bytes(Path::new("blocked"), b"bytes")
        .unwrap_err();
    let ProviderFailure::DescriptorIo {
        path: failure_path,
        operation,
        raw_code,
        ..
    } = *error.cause
    else {
        panic!("expected exclusive file creation refusal");
    };
    assert_eq!(failure_path, path);
    assert_eq!(operation, "create private provider input");
    assert_eq!(raw_code, rustix::io::Errno::EXIST.raw_os_error());
    assert!(files.file_ids.is_empty());
    assert!(files.created_files.is_empty());
    assert!(path.is_dir());
    std::fs::remove_dir(&path).unwrap();
    assert!(files.cleanup().is_empty());
}

use super::*;

pub(super) fn complete_provider_file<W>(
    mut writer: W,
    path: &Path,
    write: impl FnOnce(&mut W) -> Result<(), ProviderError>,
    close: impl FnOnce(W) -> rustix::io::Result<()>,
) -> Result<(), ProviderError> {
    let result = write(&mut writer);
    let close_result = close(writer);
    match (result, close_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(errno)) => Err(ProviderError::materialization_io(
            path,
            std::io::Error::from_raw_os_error(errno.raw_os_error()),
        )),
        (Err(mut error), Err(errno)) => {
            error.cleanup.push(ProviderCleanupFailure {
                path: path.to_owned(),
                raw_code: errno.raw_os_error(),
                message: format!("cannot close private provider writer: {errno}"),
            });
            Err(error)
        },
    }
}

pub(super) fn close_provider_writer(file: std::fs::File) -> rustix::io::Result<()> {
    let fd = file.into_raw_fd();
    // SAFETY: the consumed File transfers its live descriptor exactly once;
    // neither Drop nor a retry can close a descriptor number reused after close.
    unsafe { rustix::io::try_close(fd) }
}

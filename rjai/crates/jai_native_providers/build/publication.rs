use super::*;

pub(super) fn new_candidate_directory(output: &Path) -> Result<PathBuf, String> {
    for index in 0u32.. {
        let path = output.join(format!(
            ".provider-candidate-{}-{index}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(format!(
                    "cannot create provider candidate directory {}: {error}",
                    path.display()
                ));
            },
        }
    }
    unreachable!("the candidate counter has an unbounded range")
}

pub(super) fn payload_trees_equal(left: &Path, right: &Path) -> Result<bool, String> {
    let mut left_files = Vec::new();
    let mut right_files = Vec::new();
    collect_relative_files(left, Path::new(""), &mut left_files)?;
    collect_relative_files(right, Path::new(""), &mut right_files)?;
    left_files.sort();
    right_files.sort();
    if left_files != right_files {
        return Ok(false);
    }
    for relative in left_files {
        if fs::read(left.join(&relative))
            .map_err(|error| format!("cannot read candidate provider payload: {error}"))?
            != fs::read(right.join(&relative))
                .map_err(|error| format!("cannot read existing provider payload: {error}"))?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn prefix_provider_paths(provider: &mut ProviderBuild, payload_directory: &Path) {
    provider.configuration.relative_path =
        payload_directory.join(&provider.configuration.relative_path);
    provider.headers.include_root = payload_directory.join(&provider.headers.include_root);
    for file in &mut provider.headers.files {
        file.relative_path = payload_directory.join(&file.relative_path);
    }
    for artifact in &mut provider.artifacts {
        artifact.file.relative_path = payload_directory.join(&artifact.file.relative_path);
    }
    for notice in &mut provider.notices {
        notice.relative_path = payload_directory.join(&notice.relative_path);
    }
    for dependency in provider
        .link_dependencies
        .iter_mut()
        .chain(&mut provider.runtime_dependencies)
    {
        dependency.relative_path = payload_directory.join(&dependency.relative_path);
    }
}

pub(super) fn publish_receipt(output: &Path, receipt: BuildReceipt) -> Result<(), String> {
    fs::create_dir_all(output).map_err(|error| {
        format!(
            "cannot create producer OUT_DIR {}: {error}",
            output.display()
        )
    })?;
    let receipt_path = output.join("native-providers.json");
    let temporary = output.join(format!(".native-providers-{}.json", std::process::id()));
    let bytes = serde_json::to_vec_pretty(&receipt)
        .map_err(|error| format!("cannot serialize native provider receipt: {error}"))?;
    fs::write(&temporary, bytes).map_err(|error| {
        format!(
            "cannot write candidate provider receipt {}: {error}",
            temporary.display()
        )
    })?;
    fs::rename(&temporary, &receipt_path).map_err(|error| {
        let mut message = format!(
            "cannot publish completed provider receipt {}: {error}",
            receipt_path.display()
        );
        if let Err(cleanup) = fs::remove_file(&temporary) {
            message.push_str(&format!(
                "; cannot remove candidate {}: {cleanup}",
                temporary.display()
            ));
        }
        message
    })?;
    println!(
        "cargo:rustc-env=JAI_NATIVE_PROVIDER_BUILD_RECEIPT_PATH={}",
        receipt_path.display()
    );
    Ok(())
}

pub(super) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 0x0F) as usize] as char);
    }
    result
}

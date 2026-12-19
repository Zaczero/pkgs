//! Compile the freestanding support objects once. Each independently usable
//! archive carries the same lazy members; wasm-ld extracts each definition once.
use super::*;

pub(super) struct Support {
    objects: Vec<PathBuf>,
    source_id: [u8; 32],
    notices: PathBuf,
}

impl Support {
    pub(super) fn compile(root: &Path, scratch: &Path, cc: &Path) -> Result<Self, String> {
        let wasm = root.join("wasm64");
        let sources = freetype::recursive_source_files(&wasm, "wasm64")?;
        let mut objects = Vec::new();
        for (name, _) in &sources {
            let path = root.join(name);
            if path.extension() != Some(OsStr::new("c")) {
                continue;
            }
            let object = scratch.join(path.file_name().unwrap()).with_extension("o");
            let mut command = Command::new(cc);
            command
                .args([
                    "--target=wasm64-unknown-unknown",
                    "-ffreestanding",
                    "-O2",
                    "-mbulk-memory",
                    "-ffunction-sections",
                    "-fdata-sections",
                    "-I",
                ])
                .arg(wasm.join("sysroot/include"));
            if path.starts_with(wasm.join("math")) {
                command
                    .arg("-include")
                    .arg(wasm.join("math/features.h"))
                    .arg("-I")
                    .arg(wasm.join("math"));
            } else if path.ends_with("sjlj.c") {
                command.args(["-fwasm-exceptions", "-mllvm", "-wasm-use-legacy-eh=false"]);
            }
            freetype::run(
                command.arg("-c").arg(path).arg("-o").arg(&object),
                cc,
                "compile freestanding support",
            )?;
            objects.push(object);
        }
        let mut inputs = sources;
        inputs.push(("recipe/wasm.rs".into(), include_bytes!("wasm.rs").to_vec()));
        Ok(Self {
            objects,
            source_id: hash_source_files(inputs).map_err(|e| e.to_string())?,
            notices: wasm.join("math/COPYRIGHT"),
        })
    }

    pub(super) fn attach(
        &self,
        ar: &Path,
        archive: &Path,
        output: &Path,
        source_id: [u8; 32],
    ) -> Result<[u8; 32], String> {
        freetype::run(
            Command::new(ar).arg("rsD").arg(archive).args(&self.objects),
            ar,
            "attach guest support",
        )?;
        fs::create_dir_all(output.join("notices")).map_err(|e| e.to_string())?;
        copy_file(&self.notices, &output.join("notices/wasm-math-COPYRIGHT"))?;
        hash_source_files([
            ("provider".into(), source_id.to_vec()),
            ("wasm64-support".into(), self.source_id.to_vec()),
        ])
        .map_err(|e| e.to_string())
    }
}

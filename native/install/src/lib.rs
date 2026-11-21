//! Build-script admission for project-produced immutable native installs.
//!
//! A catalog is supplied by the project toolchain environment, not a search
//! path for arbitrary system libraries. An owner supplies a complete recipe
//! identity and emits its normal Cargo metadata on either path.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs, io};

use sha2::{Digest as _, Sha256};
mod default_inputs;
mod request_scope;
use request_scope::{REQUEST, RequestScope};
mod source_state;
pub use source_state::SourceState;

const INSTALL: &str = "GOMETRY_NATIVE_INSTALL";
const TOOLCHAIN: &str = "GOMETRY_NATIVE_TOOLCHAIN";
const CONTRACT: &str = "GOMETRY_NATIVE_CONTRACT";

/// The immutable, project-selected environment for the native producer and consumer.
pub struct Environment {
    tools: PathBuf,
    contract: String,
    declaration: PathBuf,
    cargo_build_dir: PathBuf,
    requested_cmake: Option<PathBuf>,
    native_env: BTreeMap<String, OsString>,
}

impl Environment {
    /// Return the declared sealed toolchain, if present. The declaration is
    /// from the trusted project shell/package, not from workspace source bytes.
    pub fn discover() -> Option<Self> {
        Self::discover_for(&[])
    }

    /// Accept the named Cargo metadata that only this owner consumes. These
    /// fields are not delivered to the native subprocess environment.
    pub fn discover_for(metadata: &[&str]) -> Option<Self> {
        Self::discover_profile(metadata, "native.env", "false", "2")
    }

    /// S2's ordinary dev recipe uses debug line information and its own
    /// CMake remaps, distinct from the debug-free Cargo-mapped owners.
    pub fn discover_spherical_for(metadata: &[&str]) -> Option<Self> {
        Self::discover_profile(metadata, "spherical.env", "true", "0")
    }

    fn discover_profile(
        metadata: &[&str],
        contract_name: &str,
        debug: &str,
        opt: &str,
    ) -> Option<Self> {
        println!("cargo:rerun-if-env-changed={TOOLCHAIN}");
        println!("cargo:rerun-if-env-changed={CONTRACT}");
        let environment = (|| {
            let scope = RequestScope::discover()?;
            if env::var("HOST").as_deref() != Ok("x86_64-unknown-linux-gnu")
                || env::var("TARGET").as_deref() != Ok("x86_64-unknown-linux-gnu")
                || env::var("PROFILE").as_deref() != Ok("debug")
                || env::var("DEBUG").as_deref() != Ok(debug)
                || env::var("OPT_LEVEL").as_deref() != Ok(opt)
            {
                return None;
            }
            let tools = store_root(&env::var_os(TOOLCHAIN)?)?;
            let declaration = store_root(&env::var_os(CONTRACT)?)?;
            let contract = fs::read_to_string(declaration.join(contract_name)).ok()?;
            if scope.ordinary {
                default_inputs::verify(&declaration, scope.shell_out.as_deref())?;
            }
            let native_env = verify_context(
                &contract,
                &scope.target.join("debug"),
                metadata,
                scope.ordinary,
            )?;
            Some(Self {
                tools,
                contract,
                declaration,
                cargo_build_dir: scope.build,
                requested_cmake: scope.cmake,
                native_env,
            })
        })();
        if environment.is_none() {
            RequestScope::watch_stock_inputs();
        }
        environment
    }

    /// Cargo's final intermediate build directory, not its artifact target directory.
    pub fn cargo_build_dir(&self) -> &Path {
        &self.cargo_build_dir
    }

    /// The immutable CMake executable selected before the compiler-cache wrappers.
    pub fn requested_cmake(&self) -> Option<&Path> {
        self.requested_cmake.as_deref()
    }

    /// Native settings plus the selected Cargo job's compiler inputs. Known
    /// orchestration-only keys never reach the native tools in this shape.
    pub fn native_env(&self) -> impl Iterator<Item = (&str, &OsStr)> {
        self.native_env
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_os_str()))
    }

    /// Borrow one input from the verified native subprocess environment.
    pub fn native_setting(&self, name: &str) -> Option<&OsStr> {
        self.native_env.get(name).map(OsString::as_os_str)
    }

    /// Read only the CMake-specific pins from the verified project declaration.
    /// Their absence does not change admission for non-CMake owners.
    pub fn cmake_declaration(&self) -> Option<(String, String)> {
        Some((
            fs::read_to_string(self.declaration.join("cmake.path")).ok()?,
            fs::read_to_string(self.declaration.join("mbx-cmake")).ok()?,
        ))
    }

    /// Resolve a fixed native tool through the verified immutable PATH.
    pub fn executable(&self, name: &str) -> Option<PathBuf> {
        if name.is_empty() || name.contains('/') {
            return None;
        }
        let path = self.native_env.get("PATH")?;
        for directory in env::split_paths(path) {
            let executable = directory.join(name);
            if executable.is_file() {
                let resolved = executable.canonicalize().ok()?;
                return resolved.starts_with("/nix/store").then_some(resolved);
            }
        }
        None
    }

    /// The declaration must name the owner recipe that earned portable admission.
    pub fn admits_portable_recipe(&self, recipe: &str) -> bool {
        fs::read_to_string(self.declaration.join("portable-recipes"))
            .is_ok_and(|recipes| recipes.lines().any(|name| name == recipe))
    }

    /// Launch an already-resolved immutable tool in the same native environment.
    pub fn native_command(&self, executable: &Path) -> Command {
        let mut command = Command::new(executable);
        command.env_clear().envs(self.native_env());
        command
    }

    /// Start a stable install identity for this verified native configuration.
    pub fn identity(&self, recipe: &str) -> Identity {
        let mut key = Identity::new(recipe);
        key.add(self.contract.as_bytes());
        key
    }

    /// Add exactly the selected tool and its arguments, rejecting other tools
    /// and nested wrappers. The authoritative Nix configuration is the exact
    /// post-Cargo context checked against the controlled declaration.
    pub fn tool(&self, key: &mut Identity, name: &str, command: &Command) -> Option<()> {
        let path = self.tools.join("bin").join(name);
        if command.get_program() != path || !path.is_file() {
            return None;
        }
        key.add(path.as_os_str().as_encoded_bytes());
        let args: Vec<_> = command.get_args().collect();
        key.add(&(args.len() as u64).to_le_bytes());
        for arg in args {
            key.add(arg.as_encoded_bytes());
        }
        Some(())
    }

    /// Check the pinned cc-rs target-specific selection before it can probe an
    /// unsupported or opaque custom tool. The caller uses native `HOST` only.
    pub fn selects(&self, variable: &str, name: &str) -> bool {
        let names = [
            format!("{variable}_x86_64-unknown-linux-gnu"),
            format!("{variable}_x86_64_unknown_linux_gnu"),
            format!("HOST_{variable}"),
            variable.to_owned(),
        ];
        for name in &names {
            println!("cargo:rerun-if-env-changed={name}");
        }
        names
            .iter()
            .find_map(|key| self.native_env.get(key))
            .is_some_and(|value| value == self.tools.join("bin").join(name).as_os_str())
    }

    /// Select the canonical immutable component produced with this identity.
    /// An aggregate may name each component with a link to a separate store
    /// root. Return the resolved path, not the aggregate alias, so downstream
    /// tools and identities see the same inputs when the aggregate changes.
    /// The owner validates the required output layout before emitting metadata.
    pub fn select(component: &str, identity: &str) -> Option<PathBuf> {
        let aggregate = store_root(&env::var_os(INSTALL)?)?;
        let role = Path::new(component);
        let mut parts = role.components();
        if !matches!(parts.next(), Some(std::path::Component::Normal(_))) || parts.next().is_some()
        {
            return None;
        }
        if let Some(component) = select_component(&aggregate, role, identity) {
            return Some(component);
        }
        // The fleet collection carries standard immutable catalogs by reference.
        // Catalog names do not participate in the owner selection.
        let mut selected = None;
        for entry in fs::read_dir(&aggregate).ok()? {
            let entry = entry.ok()?;
            if !entry.file_type().ok()?.is_symlink() {
                continue;
            }
            let resolved = entry.path().canonicalize().ok()?;
            let Some(catalog) = store_root(resolved.as_os_str()) else {
                continue;
            };
            if !catalog.join("catalog.json").is_file() {
                continue;
            }
            if let Some(component) = select_component(&catalog, role, identity) {
                if selected.as_ref().is_some_and(|prior| prior != &component) {
                    return None;
                }
                selected = Some(component);
            }
        }
        selected
    }
}

fn select_component(catalog: &Path, role: &Path, identity: &str) -> Option<PathBuf> {
    let entry = catalog.join(role);
    let resolved = entry.canonicalize().ok()?;
    let component = if resolved == entry {
        resolved
    } else {
        store_root(resolved.as_os_str())?
    };
    let recorded = fs::read_to_string(component.join("identity")).ok()?;
    (recorded == identity).then_some(component)
}

/// Check the *actual* post-Cargo context, not the desktop shell or cc-rs's
/// pre-wrapper command. This strict qualification file is supplied by the
/// trusted project environment, not by a checkout or the candidate archive.
/// `=` declares a required exact value; `+` declares known orchestration-only
/// keys. Every other present key declines reuse. The native tool PATH comes
/// from the declaration; loader paths still have to match the actual request.
/// `~` identifies Cargo context consumed by the pinned cc recipe.
fn verify_context(
    declaration: &str,
    rust_output: &Path,
    metadata: &[&str],
    ordinary: bool,
) -> Option<BTreeMap<String, OsString>> {
    let mut expected = BTreeMap::new();
    let mut native_env = BTreeMap::new();
    let mut known = BTreeSet::from([INSTALL, TOOLCHAIN, REQUEST, CONTRACT, "PYO3_PYTHON"]);
    for row in declaration.lines() {
        let (kind, entry) = row.split_at_checked(1)?;
        let (key, value) = if kind == "+" || kind == "~" {
            (entry, "")
        } else {
            entry.split_once('\t')?
        };
        if !known.insert(key) {
            return None;
        }
        match kind {
            "+" => (),
            "~" => {
                // cc-rs consumes these Cargo-generated context values. OUT_DIR
                // is only an output endpoint; the checked tool command binds
                // the effects of the other cc-rs settings on its actual argv.
                if let Some(value) = env::var_os(key) {
                    native_env.insert(key.to_owned(), value);
                }
            },

            "=" | "@" => {
                println!("cargo:rerun-if-env-changed={key}");
                expected.insert(key, (kind, value));
            },
            _ => return None,
        }
    }
    known.extend(metadata.iter().copied());
    // Do not log or hash ambient values. A novel input disables this shape.
    if !ordinary
        && env::vars_os().any(|(key, _)| !key.to_str().is_some_and(|key| known.contains(key)))
    {
        return None;
    }
    for (key, (kind, expected)) in expected {
        if key == "PATH" && kind == "@" {
            // Never resolve native tools through Rust's inherited shell PATH.
            // Normal source builds outside this managed request retain it.
            for directory in env::split_paths(expected) {
                if !directory.starts_with("/nix/store")
                    || directory.canonicalize().ok()? != directory
                {
                    return None;
                }
            }
            native_env.insert(key.to_owned(), OsString::from(expected));
            continue;
        }
        if ordinary && kind == "=" {
            // Ordinary tool controls were verified above; only the sealed
            // values reach the bundled native subprocesses.
            native_env.insert(key.to_owned(), OsString::from(expected));
            continue;
        }
        let value = env::var_os(key)?;
        if kind == "=" {
            if value != expected {
                return None;
            }
            native_env.insert(key.to_owned(), value);
        } else {
            let mut paths = env::split_paths(&value).peekable();
            if key == "LD_LIBRARY_PATH" && paths.peek().is_some_and(|path| path == rust_output) {
                // The managed native recipe excludes Cargo's implicit Rust
                // output path even when compiling from source. This changes
                // only the sealed native subprocess environment below.
                paths.next();
            }
            for expected in expected.split(':') {
                let path = paths.next()?.canonicalize().ok()?;
                if !path.starts_with("/nix/store") || path != Path::new(expected) {
                    return None;
                }
            }
            if paths.next().is_some() {
                return None;
            }
            native_env.insert(key.to_owned(), OsString::from(expected));
        }
    }
    Some(native_env)
}

/// Watch the optional catalog on both managed and ordinary source paths.
pub fn watch_catalog() {
    println!("cargo:rerun-if-env-changed={INSTALL}");
}

/// Mark an executing owner as not having produced a verified install yet.
/// The offloader can return replacements without projecting deletions.
pub fn invalidate_receipt(path: &Path) -> io::Result<()> {
    replace_receipt(path, b"gometry-native-nonproducer-v1\n")
}

/// Publish the producer receipt only after the installed inputs and archive
/// exist. The installer checks these bytes again before adding them to Nix.
pub fn write_receipt(path: &Path, identity: &str, files: &[(&str, &Path)]) -> io::Result<()> {
    use std::fmt::Write as _;

    let mut record = format!("gometry-native-receipt-v1\n{identity}");
    for (destination, source) in files {
        let bytes = fs::read(source)?;
        write!(record, "{destination}\t").expect("write receipt to String");
        for byte in Sha256::digest(bytes) {
            write!(record, "{byte:02x}").expect("write digest to String");
        }
        record.push('\n');
    }
    replace_receipt(path, record.as_bytes())?;
    // Cargo reports this digest in the matching build-script-executed record.
    // A file alone can survive a failed or unexported worker action.
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(record.as_bytes()) {
        write!(digest, "{byte:02x}").expect("write digest to String");
    }
    println!("cargo:rustc-env=GOMETRY_NATIVE_PRODUCER_RECEIPT={digest}");
    Ok(())
}

fn replace_receipt(path: &Path, record: &[u8]) -> io::Result<()> {
    let temporary = path.with_extension("tmp");
    fs::write(&temporary, record)?;
    fs::rename(temporary, path)
}

/// A length-framed SHA-256 identity assembled by a native build recipe.
pub struct Identity(Sha256);

impl Identity {
    pub fn new(recipe: &str) -> Self {
        let mut key = Self(Sha256::new());
        key.add(b"gometry-native-install-v1");
        key.add(recipe.as_bytes());
        key
    }

    pub fn add(&mut self, value: &[u8]) {
        self.0.update((value.len() as u64).to_le_bytes());
        self.0.update(value);
    }

    /// Bind a file's bytes under its caller-declared semantic role.
    pub fn file(&mut self, role: &str, path: &Path) -> io::Result<()> {
        self.add(role.as_bytes());
        self.add(&fs::read(path)?);
        Ok(())
    }

    /// Include an entire source directory; unknown new files (including a
    /// header that shadows an installed one) change the identity as well.
    pub fn tree(&mut self, path: &Path) -> io::Result<()> {
        let mut entries = fs::read_dir(path)?.collect::<io::Result<Vec<_>>>()?;
        entries.sort_unstable_by_key(fs::DirEntry::file_name);
        self.add(&(entries.len() as u64).to_le_bytes());
        for entry in entries {
            self.add(entry.file_name().as_encoded_bytes());
            let kind = entry.file_type()?;
            if kind.is_dir() {
                self.add(b"directory");
                self.tree(&entry.path())?;
            } else if kind.is_file() {
                self.add(b"file");
                self.add(&fs::read(entry.path())?);
            } else {
                return Err(io::Error::other("unsupported native source entry"));
            }
        }
        Ok(())
    }

    pub fn finish(self) -> String {
        use std::fmt::Write as _;

        let mut hex = String::with_capacity(65);
        for byte in self.0.finalize() {
            write!(hex, "{byte:02x}").expect("write digest to String");
        }
        hex.push('\n');
        hex
    }
}

fn store_root(value: &OsStr) -> Option<PathBuf> {
    let path = Path::new(value);
    if path.parent()? != Path::new("/nix/store") || path.canonicalize().ok()? != path {
        return None;
    }
    let (hash, name) = path.file_name()?.to_str()?.split_at_checked(32)?;
    (hash
        .bytes()
        .all(|b| b"0123456789abcdfghijklmnpqrsvwxyz".contains(&b))
        && name.starts_with('-')
        && path.is_dir())
    .then(|| path.to_path_buf())
}

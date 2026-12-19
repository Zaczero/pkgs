use std::path::Path;

macro_rules! define_module_library_identities {
    ($($identity:ident => ($module:literal, $relative_path:literal);)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[derive(serde::Serialize, serde::Deserialize)]
        /// One finite bundled native-library declaration owned by a Jai module.
        pub enum ModuleLibraryIdentity {
            $($identity,)*
        }

        impl ModuleLibraryIdentity {
            pub const ALL: &'static [Self] = &[$(Self::$identity,)*];

            pub const fn module_name(self) -> &'static str {
                match self {
                    $(Self::$identity => $module,)*
                }
            }

            pub fn relative_library_path(self) -> &'static Path {
                match self {
                    $(Self::$identity => Path::new($relative_path),)*
                }
            }
        }
    };
}

define_module_library_identities! {
    StbImage => ("stb_image", "linux/stb_image");
    StbImageWrite => ("stb_image_write", "linux/stb_image_write");
    StbImageResize => ("stb_image_resize", "linux/stb_image_resize");
    StbVorbis => ("stb_vorbis", "linux/stb_vorbis");
    FreeType => ("freetype", "linux/freetype");
}

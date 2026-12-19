//! The workload catalogue: record identities, worker spellings, and declaration workload sizes.

pub(crate) const SMALL_DECLARATION_BYTES: usize = 19_968;
pub(crate) const SMALL_DECLARATION_LINES: usize = 837;
pub(crate) const LARGE_DECLARATION_BYTES: usize = 199_979;
pub(crate) const LARGE_DECLARATION_LINES: usize = 8_044;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Workload {
    SmallDeclarations,
    LargeDeclarations,
    BasicCheck,
    GenericConditional,
    LlvmHello,
    Startup,
}

impl Workload {
    pub(crate) const ALL: [Self; 6] = [
        Self::SmallDeclarations,
        Self::LargeDeclarations,
        Self::BasicCheck,
        Self::GenericConditional,
        Self::LlvmHello,
        Self::Startup,
    ];

    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::SmallDeclarations => "declaration_check",
            Self::LargeDeclarations => "declaration_check",
            Self::BasicCheck => "basic_check",
            Self::GenericConditional => "generic_conditional_word_after_branch",
            Self::LlvmHello => "llvm_hello_build",
            Self::Startup => "startup_version",
        }
    }

    pub(crate) fn name(self, layout: &str) -> String {
        match self {
            Self::SmallDeclarations => format!(
                "{}/bytes={SMALL_DECLARATION_BYTES}/lines={SMALL_DECLARATION_LINES}/backend=check/layout={layout}",
                self.id()
            ),
            Self::LargeDeclarations => format!(
                "{}/bytes={LARGE_DECLARATION_BYTES}/lines={LARGE_DECLARATION_LINES}/backend=check/layout={layout}",
                self.id()
            ),
            Self::BasicCheck => format!("{}/module=Basic/backend=check/layout={layout}", self.id()),
            Self::GenericConditional => format!(
                "{}/module=Basic/backend=llvm/mode=build/layout={layout}",
                self.id()
            ),
            Self::LlvmHello => format!(
                "{}/module=Basic/backend=llvm/mode=build/layout={layout}",
                self.id()
            ),
            Self::Startup => format!("{}/command=--version/layout={layout}", self.id()),
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "declaration_check_small" | "declaration_check/bytes=19968" => {
                Some(Self::SmallDeclarations)
            },
            "declaration_check_large" | "declaration_check/bytes=199979" => {
                Some(Self::LargeDeclarations)
            },
            "basic_check" => Some(Self::BasicCheck),
            "generic_conditional_word_after_branch" => Some(Self::GenericConditional),
            "llvm_hello_build" => Some(Self::LlvmHello),
            "startup_version" => Some(Self::Startup),
            _ => None,
        }
    }

    pub(crate) fn requires_llvm(self) -> bool {
        matches!(self, Self::GenericConditional | Self::LlvmHello)
    }
}

impl Workload {
    pub(crate) fn source(self) -> Vec<u8> {
        match self {
            Self::SmallDeclarations => {
                generated_declarations(SMALL_DECLARATION_LINES, SMALL_DECLARATION_BYTES)
            },
            Self::LargeDeclarations => {
                generated_declarations(LARGE_DECLARATION_LINES, LARGE_DECLARATION_BYTES)
            },
            Self::BasicCheck | Self::LlvmHello => {
                b"#import \"Basic\";\nmain :: () { print(\"Hello, Sailor!\\n\"); }\n".to_vec()
            },
            Self::GenericConditional => {
                include_bytes!("fixtures/generic_conditional_word_after_branch.jai").to_vec()
            },
            Self::Startup => unreachable!("--version takes no input"),
        }
    }
}

fn generated_declarations(lines: usize, bytes: usize) -> Vec<u8> {
    let base = (0..lines)
        .map(|index| format!("decl_name_x{index:05} :: 0;\n"))
        .collect::<String>();
    assert_eq!(base.len(), lines * 23);
    let extra = bytes
        .checked_sub(base.len())
        .expect("declaration target is larger than base");
    assert_eq!(extra % 3, 0);
    let extra_lines = extra / 3;
    (0..lines)
        .map(|index| {
            let suffix = if index < extra_lines { "abc" } else { "" };
            format!("decl_name_{suffix}x{index:05} :: 0;\n")
        })
        .collect::<String>()
        .into_bytes()
}

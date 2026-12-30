pub mod init {
    tonic::include_proto!("virtax.init");
}

pub mod files {
    tonic::include_proto!("virtax.files");
}

/// What the files API's remove answers, case by case: init answers so, and
/// so does whatever stands in for init where its callers are tried, each
/// held to these same cases by a test of its own.
pub mod remove_cases {
    /// What is at the path removed.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Laid {
        File,
        /// A symlink to a directory: the link alone is removed.
        SymlinkToDirectory,
        EmptyDirectory,
        /// A directory with a file and a directory with a file in it.
        FullDirectory,
        Nothing,
    }

    /// What remove answers.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Answer {
        /// Removed, and nothing is at the path after.
        Removed,
        NotEmpty,
        NotFound,
    }

    #[derive(Clone, Copy, Debug)]
    pub struct Case {
        pub laid: Laid,
        pub recursive: bool,
        pub answer: Answer,
    }

    pub const CASES: &[Case] = &[
        Case {
            laid: Laid::File,
            recursive: false,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::File,
            recursive: true,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::SymlinkToDirectory,
            recursive: false,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::EmptyDirectory,
            recursive: false,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::EmptyDirectory,
            recursive: true,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::FullDirectory,
            recursive: false,
            answer: Answer::NotEmpty,
        },
        Case {
            laid: Laid::FullDirectory,
            recursive: true,
            answer: Answer::Removed,
        },
        Case {
            laid: Laid::Nothing,
            recursive: false,
            answer: Answer::NotFound,
        },
        Case {
            laid: Laid::Nothing,
            recursive: true,
            answer: Answer::NotFound,
        },
    ];

    /// Lays `laid` out at `at`, a path whose parent exists.
    pub fn lay(laid: Laid, at: &std::path::Path) {
        match laid {
            Laid::File => std::fs::write(at, b"x").expect("a file"),
            Laid::SymlinkToDirectory => {
                let target = at.with_extension("target");
                std::fs::create_dir(&target).expect("a directory");
                std::os::unix::fs::symlink(&target, at).expect("a symlink");
            }
            Laid::EmptyDirectory => std::fs::create_dir(at).expect("a directory"),
            Laid::FullDirectory => {
                std::fs::create_dir_all(at.join("deeper")).expect("directories");
                std::fs::write(at.join("top"), b"x").expect("a file");
                std::fs::write(at.join("deeper/leaf"), b"x").expect("a file");
            }
            Laid::Nothing => {}
        }
    }
}

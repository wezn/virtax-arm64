use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct Paths {
    pub vmm: PathBuf,
    pub vmms: PathBuf,
    pub blocks: PathBuf,
    pub held: PathBuf,
    pub taps: crate::taps::Taps,
}

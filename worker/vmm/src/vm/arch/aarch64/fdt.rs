//! A flattened device tree, version 17, as the kernel's
//! Documentation/devicetree/booting-without-of.rst lays it out.

use std::collections::BTreeMap;

const MAGIC: u32 = 0xd00d_feed;
const VERSION: u32 = 17;
const LAST_COMPATIBLE: u32 = 16;
const HEADER: usize = 40;
const BEGIN_NODE: u32 = 1;
const END_NODE: u32 = 2;
const PROPERTY: u32 = 3;
const END: u32 = 9;

#[derive(Debug, Default)]
pub struct Tree {
    structure: Vec<u8>,
    strings: Vec<u8>,
    names: BTreeMap<String, u32>,
    open: usize,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Unfinished {
    #[error("{0} nodes of the device tree are not closed")]
    Open(usize),
    #[error("the device tree is larger than its offsets can say")]
    TooLarge,
}

impl Tree {
    pub fn begin(&mut self, name: &str) {
        self.word(BEGIN_NODE);
        self.structure.extend_from_slice(name.as_bytes());
        self.structure.push(0);
        self.pad();
        self.open += 1;
    }

    pub fn end(&mut self) {
        self.word(END_NODE);
        self.open = self.open.saturating_sub(1);
    }

    pub fn bytes(&mut self, name: &str, value: &[u8]) {
        let at = self.name(name);
        self.word(PROPERTY);
        self.word(u32::try_from(value.len()).unwrap_or(u32::MAX));
        self.word(at);
        self.structure.extend_from_slice(value);
        self.pad();
    }

    pub fn empty(&mut self, name: &str) {
        self.bytes(name, &[]);
    }

    pub fn cells(&mut self, name: &str, cells: &[u32]) {
        let value: Vec<u8> = cells.iter().flat_map(|cell| cell.to_be_bytes()).collect();
        self.bytes(name, &value);
    }

    pub fn cell(&mut self, name: &str, cell: u32) {
        self.cells(name, &[cell]);
    }

    pub fn quad(&mut self, name: &str, value: u64) {
        self.bytes(name, &value.to_be_bytes());
    }

    pub fn text(&mut self, name: &str, value: &str) {
        self.texts(name, &[value]);
    }

    pub fn texts(&mut self, name: &str, values: &[&str]) {
        let mut value = Vec::new();
        for text in values {
            value.extend_from_slice(text.as_bytes());
            value.push(0);
        }
        self.bytes(name, &value);
    }

    pub fn finish(mut self) -> Result<Vec<u8>, Unfinished> {
        if self.open != 0 {
            return Err(Unfinished::Open(self.open));
        }
        self.word(END);
        let reserved_at = HEADER;
        let reserved_size = 16;
        let structure_at = reserved_at + reserved_size;
        let strings_at = structure_at + self.structure.len();
        let total = strings_at + self.strings.len();
        let size = |value: usize| u32::try_from(value).map_err(|_| Unfinished::TooLarge);
        let mut out = Vec::with_capacity(total);
        for word in [
            MAGIC,
            size(total)?,
            size(structure_at)?,
            size(strings_at)?,
            size(reserved_at)?,
            VERSION,
            LAST_COMPATIBLE,
            0,
            size(self.strings.len())?,
            size(self.structure.len())?,
        ] {
            out.extend_from_slice(&word.to_be_bytes());
        }
        out.extend_from_slice(&[0; 16]);
        out.extend_from_slice(&self.structure);
        out.extend_from_slice(&self.strings);
        Ok(out)
    }

    fn name(&mut self, name: &str) -> u32 {
        if let Some(at) = self.names.get(name) {
            return *at;
        }
        let at = u32::try_from(self.strings.len()).unwrap_or(u32::MAX);
        self.strings.extend_from_slice(name.as_bytes());
        self.strings.push(0);
        self.names.insert(name.to_owned(), at);
        at
    }

    fn word(&mut self, word: u32) {
        self.structure.extend_from_slice(&word.to_be_bytes());
    }

    fn pad(&mut self) {
        while !self.structure.len().is_multiple_of(4) {
            self.structure.push(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(bytes: &[u8]) -> Vec<u32> {
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| u32::from_be_bytes(*chunk))
            .collect()
    }

    #[test]
    fn a_root_with_one_property_is_laid_out_as_the_format_says_with_no_reservations() {
        let mut tree = Tree::default();
        tree.begin("");
        tree.cell("#size-cells", 2);
        tree.end();
        let bytes = tree.finish().unwrap();
        let strings = b"#size-cells\0";
        assert_eq!(
            words(&bytes[..40]),
            [
                MAGIC,
                u32::try_from(bytes.len()).unwrap(),
                56,
                88,
                40,
                17,
                16,
                0,
                12,
                32
            ]
        );
        assert_eq!(&bytes[40..56], &[0; 16]);
        assert_eq!(
            words(&bytes[56..88]),
            [BEGIN_NODE, 0, PROPERTY, 4, 0, 2, END_NODE, END]
        );
        assert_eq!(&bytes[88..], strings);
    }

    #[test]
    fn names_are_kept_once_and_values_padded_to_words() {
        let mut tree = Tree::default();
        tree.begin("node@1");
        tree.text("compatible", "abc");
        tree.text("compatible", "abcd");
        tree.end();
        let bytes = tree.finish().unwrap();
        let structure = &bytes[56..];
        assert_eq!(&structure[4..12], b"node@1\0\0");
        assert_eq!(words(&structure[12..24]), [PROPERTY, 4, 0]);
        assert_eq!(&structure[24..28], b"abc\0");
        assert_eq!(words(&structure[28..40]), [PROPERTY, 5, 0]);
        assert_eq!(&structure[40..48], b"abcd\0\0\0\0");
        assert!(bytes.ends_with(b"compatible\0"));
    }

    #[test]
    fn an_open_node_is_not_finished() {
        let mut tree = Tree::default();
        tree.begin("");
        assert_eq!(tree.finish(), Err(Unfinished::Open(1)));
    }
}

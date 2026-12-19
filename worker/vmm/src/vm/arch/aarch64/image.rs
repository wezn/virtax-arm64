//! The header of an arm64 kernel Image, as Documentation/arch/arm64/booting.rst
//! gives it: where in its 2 MiB-aligned place it goes, and how much room it
//! takes there once running.

const MAGIC: u32 = 0x644d_5241;
const MAGIC_AT: usize = 56;
pub const HEADER: usize = 64;
const DEFAULT_OFFSET: u64 = 0x8_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub text_offset: u64,
    pub image_size: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NotAnImage {
    #[error("the kernel is shorter than an arm64 Image's header")]
    Short,
    #[error("the kernel has no arm64 Image magic (a compressed vmlinuz must be unpacked first)")]
    Magic,
}

fn quad(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(word)
}

impl Header {
    pub fn read(bytes: &[u8]) -> Result<Self, NotAnImage> {
        if bytes.len() < HEADER {
            return Err(NotAnImage::Short);
        }
        let mut magic = [0; 4];
        magic.copy_from_slice(&bytes[MAGIC_AT..MAGIC_AT + 4]);
        if u32::from_le_bytes(magic) != MAGIC {
            return Err(NotAnImage::Magic);
        }
        let image_size = quad(bytes, 16);
        let text_offset = match image_size {
            0 => DEFAULT_OFFSET,
            _ => quad(bytes, 8),
        };
        Ok(Self {
            text_offset,
            image_size,
        })
    }

    pub fn span(&self, length: u64) -> u64 {
        self.image_size.max(length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(text_offset: u64, image_size: u64) -> Vec<u8> {
        let mut bytes = vec![0; HEADER + 16];
        bytes[8..16].copy_from_slice(&text_offset.to_le_bytes());
        bytes[16..24].copy_from_slice(&image_size.to_le_bytes());
        bytes[MAGIC_AT..MAGIC_AT + 4].copy_from_slice(b"ARM\x64");
        bytes
    }

    #[test]
    fn a_header_says_its_offset_and_size() {
        assert_eq!(
            Header::read(&image(0, 0x200_0000)),
            Ok(Header {
                text_offset: 0,
                image_size: 0x200_0000
            })
        );
    }

    #[test]
    fn an_old_header_without_a_size_is_at_the_old_offset() {
        assert_eq!(
            Header::read(&image(0x1234, 0)).unwrap().text_offset,
            DEFAULT_OFFSET
        );
    }

    #[test]
    fn a_gzip_or_a_short_file_is_no_image() {
        assert_eq!(Header::read(&[0x1f, 0x8b]), Err(NotAnImage::Short));
        let mut gzip = image(0, 1);
        gzip[MAGIC_AT] = 0;
        assert_eq!(Header::read(&gzip), Err(NotAnImage::Magic));
    }
}

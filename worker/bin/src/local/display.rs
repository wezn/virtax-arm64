//! Fetch the current scanout over the host-only renderer control socket.
//! The renderer owns the decoded pixels. No direct access to guest RAM.
use super::Service;
use anyhow::{Context, Result, bail, ensure};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::timeout,
};

const LIMIT: usize = 8 * 1024 * 1024;

pub(super) async fn frame(service: &Service, id: &str) -> Result<Vec<u8>> {
    let machine = service.store.machine(id)?;
    let net = service.store.network(&machine.network)?;
    ensure!(
        net.virgl && net.display,
        "this machine has no virtual monitor"
    );
    let permit = Arc::clone(&service.viewers)
        .try_acquire_owned()
        .context("all monitor read slots are busy")?;
    let dir = service.store.dir("machines", id)?;
    let raw = timeout(Duration::from_secs(4), read(&dir))
        .await
        .context("renderer timed out while reading the display")??;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        encode(&raw)
    })
    .await?
}

async fn read(dir: &Path) -> Result<Vec<u8>> {
    let mut socket = UnixStream::connect(dir.join("virgl.ctrl"))
        .await
        .context("the virtual monitor is offline")?;
    socket.write_all(b"P").await?;
    let mut raw = Vec::new();
    socket.take(LIMIT as u64 + 1).read_to_end(&mut raw).await?;
    ensure!(raw.len() <= LIMIT, "oversized display frame");
    Ok(raw)
}

// Parse exactly the renderer's fixed header. Whitespace in the first pixel
// is significant, so a general-purpose whitespace split would corrupt it.
fn encode(data: &[u8]) -> Result<Vec<u8>> {
    if data.starts_with(b"{") {
        let error: serde_json::Value = serde_json::from_slice(data)?;
        bail!(
            "{}",
            error["error"]
                .as_str()
                .unwrap_or("display frame unavailable")
        );
    }
    let mut parts = data.splitn(4, |byte| *byte == b'\n');
    ensure!(
        parts.next() == Some(b"P6".as_slice()),
        "not a display frame"
    );
    let size = parts.next().context("missing display size")?;
    let (width, height) = std::str::from_utf8(size)?
        .split_once(' ')
        .context("invalid display size")?;
    let (width, height) = (width.parse::<u32>()?, height.parse::<u32>()?);
    ensure!(
        (1..=4096).contains(&width) && (1..=4096).contains(&height),
        "unsupported display size"
    );
    ensure!(
        parts.next() == Some(b"255".as_slice()),
        "invalid display color depth"
    );
    let rgb = parts.next().context("missing display pixels")?;
    ensure!(
        rgb.len() == (width * height * 3) as usize,
        "wrong display pixel count"
    );
    let mut image = Vec::new();
    let mut encoder = png::Encoder::new(&mut image, width, height);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    encoder.set_compression(png::Compression::Fastest);
    let mut writer = encoder.write_header()?;
    writer.write_image_data(rgb)?;
    writer.finish()?;
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_pixel_is_binary_even_when_it_looks_like_a_delimiter() -> Result<()> {
        let pixels = b"\n \t\x00\xff\x00";
        let bytes = encode(&[b"P6\n2 1\n255\n".as_slice(), pixels].concat())?;
        let mut decoder = png::Decoder::new(std::io::Cursor::new(bytes)).read_info()?;
        let mut out = [0; 6];
        let info = decoder.next_frame(&mut out)?;
        assert_eq!((info.width, info.height), (2, 1));
        assert_eq!(&out, pixels);
        Ok(())
    }

    #[test]
    fn damaged_frames_and_missing_outputs_are_reported() {
        for input in [
            "",
            "P5\n1 1\n255\nabc",
            "P6\n0 0\n255\n",
            "P6\n4294967295 2\n255\n",
            "P6\n1 1\n255\na",
            "P6\n1 1\n255\nabcde",
            "P6\n1 1\n256\nabc",
        ] {
            assert!(encode(input.as_bytes()).is_err());
        }
        let error = encode(br#"{"ok":false,"error":"no scanout"}"#).unwrap_err();
        assert_eq!(error.to_string(), "no scanout");
    }
}

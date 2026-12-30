use std::error::Error;
use std::fs::File;
use std::path::PathBuf;

use virtax_images::{ImageName, Public, Reach, convert, empty, finish, resolve};

fn main() -> Result<(), Box<dyn Error>> {
    let usage = "usage: disk <image name|empty> <path> <size in bytes>";
    let [from, path, size] =
        <[String; 3]>::try_from(std::env::args().skip(1).collect::<Vec<_>>()).map_err(|_| usage)?;
    let path = PathBuf::from(path);
    let size: u64 = size.parse().map_err(|_| usage)?;
    let mut file = File::create_new(&path)?;
    match from.as_str() {
        "empty" => {
            empty(&mut file)?;
        }
        image => {
            let image = ImageName::new(image);
            let digest = resolve(&image, None, &Reach::Public(Public::default()))?;
            let converted = convert(
                &image,
                &digest,
                None,
                &Reach::Public(Public::default()),
                path.parent().unwrap_or(&path),
                &mut file,
            )?;
            println!("{:?}", converted.says);
        }
    }
    drop(file);
    finish(&path, size)?;
    Ok(())
}

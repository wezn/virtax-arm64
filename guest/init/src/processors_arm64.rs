//! On arm64 init brings no processor online and takes none offline: the
//! guest module does, by the processors the vmm gives the machine
//! (guest/kernel), and the vmm refuses to start any other.

pub async fn online() {}

//! The device id the TIDAL app remembers a receiver by.
//!
//! Computed the way tidal-connect-ng does, so that replacing that receiver with this one
//! does not make the app see a new device: md5(md5("tisoc" + machine id + "cosit") + seed),
//! in lowercase hex at both steps. The seed is hashed in even when empty.

use md5::{Digest, Md5};

fn md5_hex(text: &str) -> String {
    hex::encode(Md5::digest(text.as_bytes()))
}

/// `machine_id` is the first line of /etc/machine-id.
pub fn device_id(machine_id: &str, seed: &str) -> String {
    let base = md5_hex(&format!("tisoc{machine_id}cosit"));
    md5_hex(&format!("{base}{seed}"))
}

/// Reads the first line of a machine-id file.
pub fn read_machine_id(path: &std::path::Path) -> anyhow::Result<String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("cannot read the machine id from {}: {e}", path.display()))?;
    let line = text.lines().next().unwrap_or("").trim();
    anyhow::ensure!(!line.is_empty(), "{} is empty", path.display());
    Ok(line.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_twice_even_without_a_seed() {
        let base = md5_hex("tisocabccosit");
        assert_eq!(device_id("abc", ""), md5_hex(&base));
        assert_ne!(device_id("abc", ""), base);
        assert_eq!(device_id("abc", "").len(), 32);
    }

    #[test]
    fn seed_and_machine_id_both_change_it() {
        assert_ne!(device_id("abc", ""), device_id("abc", "test"));
        assert_ne!(device_id("abc", ""), device_id("abd", ""));
    }
}

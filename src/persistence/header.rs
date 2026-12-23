//! Immutable identity outside redb's mutable pages. Crash repair can take
//! minutes, but a mismatched companion must be rejected before admission.
use super::*;
use std::io::{Read, Write};

const MAGIC: &[u8; 8] = b"KIQPAIR3";
pub(super) const SIZE: u64 = 4096;

pub(super) fn read(mut file: &std::fs::File) -> io::Result<Option<u128>> {
    if file.metadata()?.len() < 8 {
        return Ok(None);
    }
    let mut magic = [0; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Ok(None);
    }
    let mut id = [0; 16];
    file.read_exact(&mut id)?;
    let mut check = [0; 16];
    file.read_exact(&mut check)?;
    let id = u128::from_le_bytes(id);
    if id != !u128::from_le_bytes(check) || file.metadata()?.len() <= SIZE {
        return Err(invalid());
    }
    Ok(Some(id))
}

pub(super) fn verify(path: &Path, id: u128) -> io::Result<()> {
    if read(&std::fs::File::open(path)?)? != Some(id) {
        return Err(error("missing or mismatched .ingress companion"));
    }
    Ok(())
}

// Only initial creation or snapshot activation copies the file. A crash
// before rename leaves the paired redb transaction available for retry.
pub(crate) fn install(path: &Path, id: u128) -> io::Result<()> {
    use std::io::Seek;
    let mut source = std::fs::File::open(path)?;
    if read(&source)?.is_some() {
        return verify(path, id);
    }
    source.rewind()?;
    let mut temp = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
    temp.write_all(MAGIC)?;
    temp.write_all(&id.to_le_bytes())?;
    temp.write_all(&(!id).to_le_bytes())?;
    temp.seek(io::SeekFrom::Start(SIZE))?;
    io::copy(&mut source, &mut temp)?;
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    Ok(())
}

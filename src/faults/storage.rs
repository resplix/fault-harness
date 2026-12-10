use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use wal_rs::{Frame, HEADER_LEN};

use crate::worker::PAYLOADS;

pub(crate) fn inject_torn_tail(dir: &Path, bytes: usize) -> io::Result<u64> {
    let path = dir.join("seg-1.wal");
    let mut file = OpenOptions::new().append(true).open(path)?;
    let original = file.metadata()?.len();
    let frame = Frame::new(2, PAYLOADS[2].to_vec()).map_err(io::Error::other)?;
    let mut encoded = Vec::new();
    frame.encode_into(&mut encoded);
    file.write_all(&encoded[..bytes])?;
    file.sync_all()?;
    Ok(original)
}

pub(crate) fn corrupt_confirmed_payload(dir: &Path) -> io::Result<Vec<u8>> {
    let path = dir.join("seg-0.wal");
    let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
    let expected = HEADER_LEN + PAYLOADS[0].len();
    if file.metadata()?.len() != expected as u64 {
        return Err(io::Error::other(
            "unexpected size of the committed first segment",
        ));
    }
    let mut data = vec![0; expected];
    file.read_exact(&mut data)?;
    data[HEADER_LEN] ^= 1;
    file.seek(SeekFrom::Start(HEADER_LEN as u64))?;
    file.write_all(&data[HEADER_LEN..HEADER_LEN + 1])?;
    file.sync_all()?;
    Ok(data)
}

pub(crate) fn assert_same_file(path: &Path, expected: &[u8]) -> io::Result<()> {
    if fs::metadata(path)?.len() != expected.len() as u64 || fs::read(path)? != expected {
        return Err(io::Error::other(
            "recovery modified a corrupt confirmed segment",
        ));
    }
    Ok(())
}

//! Single-writer append-only store. A complete frame is one atomic ledger transaction.
use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Seek, Write},
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};

const MAGIC: &[u8; 8] = b"SRFPPS01";
const FRAME: &[u8; 4] = b"TX01";
const HEADER_SIZE: usize = 16;
pub(super) const MAX_FRAME: usize = 8 * 1024 * 1024;

pub(super) struct Wal {
    file: File,
    frames: Vec<(u64, u32, u32)>, // payload offset, length, checksum by commit sequence
    poisoned: bool,
}

impl Wal {
    pub fn open(
        path: &Path,
        create: bool,
        mut replay: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(create)
            .truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(path)
            .with_context(|| format!("opening {}", path.display()))?;
        file.try_lock()
            .context("FPPS journal requires exclusive ownership")?;
        let initial_len = file.metadata()?.len();
        if create && initial_len < MAGIC.len() as u64 {
            let n = initial_len as usize;
            let mut prefix = [0; 8];
            file.read_exact(&mut prefix[..n])?;
            ensure!(
                MAGIC.starts_with(&prefix[..n]),
                "unrecognized FPPS journal format"
            );
            file.write_all(&MAGIC[n..])?;
            file.sync_all()?;
        } else {
            let mut magic = [0; 8];
            file.read_exact(&mut magic)
                .context("incomplete FPPS file header")?;
            ensure!(&magic == MAGIC, "unrecognized FPPS journal format");
        }
        // Persist the directory entry, also after a previous process died during creation.
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?
            .sync_all()
            .context("syncing FPPS journal directory")?;
        let end = file.metadata()?.len();
        let mut offset = MAGIC.len() as u64;
        let mut payload = Vec::new();
        let mut frames = Vec::new();
        while offset < end {
            let mut header = [0u8; HEADER_SIZE];
            let available = (end - offset).min(HEADER_SIZE as u64) as usize;
            file.read_exact(&mut header[..available])?;
            let magic_bytes = available.min(FRAME.len());
            ensure!(
                header[..magic_bytes] == FRAME[..magic_bytes],
                "invalid frame marker at byte {offset}"
            );
            if available < HEADER_SIZE {
                break;
            }
            let len = u32::from_le_bytes(header[4..8].try_into()?);
            // A damaged length must not masquerade as an incomplete tail and truncate history.
            ensure!(
                u32::from_le_bytes(header[8..12].try_into()?) == !len
                    && (1..=MAX_FRAME).contains(&(len as usize)),
                "invalid frame length at byte {offset}"
            );
            if end - offset - (HEADER_SIZE as u64) < u64::from(len) {
                break;
            }
            payload.resize(len as usize, 0);
            file.read_exact(&mut payload)?;
            let checksum = u32::from_le_bytes(header[12..16].try_into()?);
            ensure!(
                crc32fast::hash(&payload) == checksum,
                "frame checksum mismatch at byte {offset}"
            );
            replay(&payload).with_context(|| format!("invalid transaction at byte {offset}"))?;
            frames.push((offset + HEADER_SIZE as u64, len, checksum));
            offset += HEADER_SIZE as u64 + u64::from(len);
        }
        if offset < end {
            file.set_len(offset)?;
        }
        // A prior writer may have died after writing a full frame but before sync/ACK.
        // Deduplicated retries may only succeed once those recovered bytes are durable.
        file.sync_all()?;
        file.seek(std::io::SeekFrom::Start(offset))?;
        Ok(Self {
            file,
            frames,
            poisoned: false,
        })
    }

    pub fn ready(&self) -> Result<()> {
        ensure!(
            !self.poisoned,
            "journal I/O outcome unknown; reopen before retry"
        );
        Ok(())
    }

    pub fn append(&mut self, payload: &[u8]) -> Result<()> {
        self.ready()?;
        ensure!(
            (1..=MAX_FRAME).contains(&payload.len()),
            "FPPS transaction exceeds frame limit"
        );
        let len = u32::try_from(payload.len())?;
        let mut header = [0; HEADER_SIZE];
        header[..4].copy_from_slice(FRAME);
        header[4..8].copy_from_slice(&len.to_le_bytes());
        header[8..12].copy_from_slice(&(!len).to_le_bytes());
        let checksum = crc32fast::hash(payload);
        header[12..].copy_from_slice(&checksum.to_le_bytes());
        self.poisoned = true;
        let offset = self.file.seek(std::io::SeekFrom::End(0))?;
        self.file.write_all(&header)?;
        self.file.write_all(payload)?;
        self.file.sync_all().context("syncing FPPS transaction")?;
        self.frames
            .push((offset + HEADER_SIZE as u64, len, checksum));
        self.poisoned = false;
        Ok(())
    }

    pub fn next(&mut self, after: usize) -> Result<Option<Vec<u8>>> {
        self.ready()?;
        ensure!(after <= self.frames.len(), "cursor is beyond journal end");
        let Some(&(offset, len, checksum)) = self.frames.get(after) else {
            return Ok(None);
        };
        self.file.seek(std::io::SeekFrom::Start(offset))?;
        let mut payload = vec![0; len as usize];
        self.file.read_exact(&mut payload)?;
        ensure!(
            crc32fast::hash(&payload) == checksum,
            "frame checksum mismatch at byte {offset}"
        );
        Ok(Some(payload))
    }
}

/// Read one bounded JSON value per line without allocating an unbounded line.
pub(super) fn read_line(input: &mut impl std::io::BufRead, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    loop {
        let bytes = match input.fill_buf() {
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            other => other?,
        };
        if bytes.is_empty() {
            return Ok(!line.is_empty());
        }
        let end = bytes.iter().position(|&b| b == b'\n');
        let n = end.unwrap_or(bytes.len());
        if n > MAX_FRAME - line.len() {
            bail!("FPPS input exceeds frame limit");
        }
        line.extend_from_slice(&bytes[..n]);
        input.consume(n + usize::from(end.is_some()));
        if end.is_some() {
            return Ok(true);
        }
    }
}

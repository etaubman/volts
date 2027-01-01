//! Checked little-endian row and tombstone records. A separate prefix CRC
//! prevents length corruption in the middle looking like an incomplete tail.

use super::{invalid, History};
use std::{
    io::{self, Read, Write},
    sync::Arc,
};

const NAME_CAP: usize = 1024;
const BODY_CAP: usize = 1024 * 1024;
const PREFIX: usize = 12;
const FIXED: usize = 116;
const AUX: usize = 8;
const MAX: usize = FIXED + AUX + 2 * (NAME_CAP + BODY_CAP);
const MAGIC: &[u8; 4] = b"VNR2";
const REPLACE: u8 = 1;
const TOMBSTONE: u8 = 2;
const REVISION: u8 = 1;
const PRODUCER: u16 = 1;
const PREIMAGE: u8 = 1;

// A short read is repairable only if each available byte is consistent
// with an append at the next offset. Never pad missing bytes with zeroes
// and validate the resulting invented record.
fn matching(bytes: &[u8], at: usize, expected: &[u8]) -> io::Result<()> {
    let present = bytes.get(at..).unwrap_or_default();
    if !expected.starts_with(&present[..expected.len().min(present.len())]) {
        return Err(invalid("incompatible partial native record"));
    }
    Ok(())
}

// Smallest in-range value with the observed low bytes of an LE integer.
fn bounded(bytes: &[u8], at: usize, width: usize, min: u64, max: u64) -> io::Result<u64> {
    let mut field = [0; 8];
    let count = width.min(bytes.len().saturating_sub(at));
    if count != 0 {
        field[..count].copy_from_slice(&bytes[at..at + count]);
    }
    let mut value = u64::from_le_bytes(field);
    if value < min && count < width {
        let step = 1u64 << (count * 8);
        value += (min - value).div_ceil(step) * step;
    }
    if !(min..=max).contains(&value) {
        return Err(invalid("impossible partial native field"));
    }
    Ok(value)
}

fn partial_name(bytes: &[u8], at: usize, len: usize, producer: bool) -> io::Result<()> {
    let text = bytes.get(at..).unwrap_or_default();
    let valid = match std::str::from_utf8(&text[..len.min(text.len())]) {
        Ok(s) => s,
        Err(e) if e.error_len().is_none() && text.len() < len => {
            std::str::from_utf8(&text[..e.valid_up_to()]).unwrap()
        }
        Err(_) => return Err(invalid("invalid partial native identity")),
    };
    if producer && valid.chars().any(char::is_control) {
        return Err(invalid("invalid partial native producer"));
    }
    Ok(())
}

/// A committed replacement or deletion. Version is the original commit
/// offset, including in sparse cuts. The previous version also survives
/// reinsertion after a tombstone. A retained preimage lets a filtered reader
/// observe an exit when the preceding event has expired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRecord {
    pub offset: u64,
    pub version: u64,
    pub previous_version: u64,
    pub ingest_ns: u64,
    pub key: String,
    pub body: Option<Arc<[u8]>>,
    pub previous: Option<Arc<[u8]>>,
    pub producer: Option<(String, u64)>,
    pub digest: [u8; 32],
}

impl NativeRecord {
    // Cold path only. Inspect the available bytes after UnexpectedEof,
    // including partial checksums and the available prior image.
    pub(super) fn check_tail(
        input: &mut impl Read,
        size: u64,
        id: &[u8; 32],
        offset: u64,
        history: &History,
    ) -> io::Result<()> {
        if size >= (PREFIX + MAX + 4) as u64 {
            return Err(invalid("oversized native tail"));
        }
        let mut bytes = vec![0; size as usize];
        input.read_exact(&mut bytes)?;
        matching(&bytes, 0, MAGIC)?;
        // At least one key byte and one body or preimage byte.
        let len = bounded(&bytes, 4, 4, (FIXED + 2) as u64, MAX as u64)? as usize;
        if bytes.len() < 8 {
            return Ok(());
        }
        matching(&bytes, 8, &crc32c::crc32c(&bytes[..8]).to_le_bytes())?;
        if bytes.len() <= PREFIX {
            return Ok(());
        }
        let end = PREFIX + len;
        if bytes.len() >= end + 4 {
            return Err(invalid("complete native record at torn tail"));
        }
        if bytes.len() > end {
            matching(&bytes, end, &crc32c::crc32c(&bytes[..end]).to_le_bytes())?;
        }
        let h = &bytes[PREFIX..bytes.len().min(end)];
        let deleted = match h[0] {
            REPLACE => false,
            TOMBSTONE => true,
            _ => return Err(invalid("unknown partial native record kind")),
        };
        matching(h, 1, &[REVISION])?;
        let producer = bounded(h, 2, 2, 0, PRODUCER as u64)? != 0;
        matching(h, 4, &(FIXED as u32).to_le_bytes())?;
        matching(h, 8, &offset.to_le_bytes())?;
        let prior = bounded(h, 16, 8, u64::from(deleted), offset - 1)?;
        matching(h, 32, id)?;
        let key = bounded(h, 64, 2, 1, NAME_CAP as u64)? as usize;
        let name = if producer {
            bounded(h, 66, 2, 1, NAME_CAP as u64)? as usize
        } else {
            matching(h, 66, &[0; 2])?;
            0
        };
        let body = if deleted {
            matching(h, 68, &[0; 4])?;
            0
        } else {
            bounded(h, 68, 4, 1, BODY_CAP as u64)? as usize
        };
        let base = FIXED + key + name + body;
        if base + if deleted { AUX + 1 } else { 0 } > len {
            return Err(invalid("impossible partial native dimensions"));
        }
        if h.len() < 72 {
            return Ok(());
        }
        let aux = len - base;
        if aux != 0 && (aux <= AUX || aux > BODY_CAP + AUX || prior == 0) {
            return Err(invalid("impossible partial native preimage"));
        }
        matching(h, 72, &(aux as u32).to_le_bytes())?;
        if producer {
            bounded(h, 76, 8, 1, u64::MAX)?;
        } else {
            matching(h, 76, &[0; 40])?;
        }
        partial_name(h, FIXED, key, false)?;
        partial_name(h, FIXED + key, name, true)?;
        if h.len() >= FIXED + key {
            let key = std::str::from_utf8(&h[FIXED..FIXED + key]).unwrap();
            let old = history.0.get(key);
            let previous = old.and_then(|r| r.body.as_deref());
            if prior != old.map_or(0, |r| r.version)
                || aux != previous.map_or(0, |image| AUX + image.len())
            {
                return Err(invalid("partial native record disagrees with key history"));
            }
            if let Some(image) = previous {
                matching(h, base, &[PREIMAGE, REVISION, 0, 0])?;
                matching(h, base + 4, &(image.len() as u32).to_le_bytes())?;
                matching(h, base + AUX, image)?;
            }
        }
        Ok(())
    }

    /// Complete encoded size, also charged against a replay page.
    pub fn encoded_len(&self) -> usize {
        PREFIX
            + FIXED
            + 4
            + self.key.len()
            + self.producer.as_ref().map_or(0, |(id, _)| id.len())
            + self.body.as_deref().map_or(0, <[u8]>::len)
            + self.previous.as_deref().map_or(0, |old| AUX + old.len())
    }

    pub(super) fn validate(&self) -> io::Result<()> {
        if self.offset == 0
            || self.version != self.offset
            || self.previous_version >= self.offset
            || (self.previous.is_some() && self.previous_version == 0)
            || (self.body.is_none() && self.previous.is_none())
            || !(1..=NAME_CAP).contains(&self.key.len())
            || self.producer.as_ref().is_some_and(|(id, seq)| {
                !(1..=NAME_CAP).contains(&id.len()) || *seq == 0 || id.chars().any(char::is_control)
            })
            || (self.producer.is_none() && self.digest != [0; 32])
            || [&self.body, &self.previous]
                .into_iter()
                .flatten()
                .any(|bytes| !(1..=BODY_CAP).contains(&bytes.len()))
        {
            return Err(invalid("invalid native record dimensions"));
        }
        Ok(())
    }

    pub(super) fn write(&self, out: &mut impl Write, id: &[u8; 32]) -> io::Result<()> {
        self.validate()?;
        let body = self.body.as_deref().unwrap_or_default();
        let previous = self.previous.as_deref().unwrap_or_default();
        let (producer, seq, flags) = self
            .producer
            .as_ref()
            .map_or(("", 0, 0), |(p, s)| (p.as_str(), *s, PRODUCER));
        let mut aux = [0; AUX];
        aux[0] = PREIMAGE;
        aux[1] = REVISION;
        aux[4..8].copy_from_slice(&(previous.len() as u32).to_le_bytes());
        let aux = if previous.is_empty() {
            &[][..]
        } else {
            &aux[..]
        };
        let mut header = [0; PREFIX + FIXED];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&((self.encoded_len() - PREFIX - 4) as u32).to_le_bytes());
        let checksum = crc32c::crc32c(&header[..8]);
        header[8..12].copy_from_slice(&checksum.to_le_bytes());
        let h = &mut header[PREFIX..];
        h[0] = if body.is_empty() { TOMBSTONE } else { REPLACE };
        h[1] = REVISION;
        h[2..4].copy_from_slice(&flags.to_le_bytes());
        h[4..8].copy_from_slice(&(FIXED as u32).to_le_bytes());
        h[8..16].copy_from_slice(&self.offset.to_le_bytes());
        h[16..24].copy_from_slice(&self.previous_version.to_le_bytes());
        h[24..32].copy_from_slice(&self.ingest_ns.to_le_bytes());
        h[32..64].copy_from_slice(id);
        h[64..66].copy_from_slice(&(self.key.len() as u16).to_le_bytes());
        h[66..68].copy_from_slice(&(producer.len() as u16).to_le_bytes());
        h[68..72].copy_from_slice(&(body.len() as u32).to_le_bytes());
        h[72..76].copy_from_slice(&((aux.len() + previous.len()) as u32).to_le_bytes());
        h[76..84].copy_from_slice(&seq.to_le_bytes());
        h[84..116].copy_from_slice(&self.digest);
        let mut crc = 0;
        for bytes in [
            header.as_slice(),
            self.key.as_bytes(),
            producer.as_bytes(),
            body,
            aux,
            previous,
        ] {
            crc = crc32c::crc32c_append(crc, bytes);
            out.write_all(bytes)?;
        }
        out.write_all(&crc.to_le_bytes())
    }

    /// Called only when a segment has bytes left or a checkpoint promises
    /// another record. A partial *matching* prefix yields UnexpectedEof.
    pub(super) fn read(input: &mut impl Read, id: &[u8; 32]) -> io::Result<Self> {
        let mut prefix = [0u8; PREFIX];
        for (byte, expected) in prefix[..4].iter_mut().zip(MAGIC) {
            input.read_exact(std::slice::from_mut(byte))?;
            if byte != expected {
                return Err(invalid("unrecognized native record"));
            }
        }
        input.read_exact(&mut prefix[4..])?;
        let len = u32::from_le_bytes(prefix[4..8].try_into().unwrap()) as usize;
        if !(FIXED..=MAX).contains(&len)
            || crc32c::crc32c(&prefix[..8]).to_le_bytes() != prefix[8..12]
        {
            return Err(invalid("native record length or prefix checksum mismatch"));
        }
        let mut payload = vec![0; len];
        input.read_exact(&mut payload)?;
        let mut checksum = [0; 4];
        input.read_exact(&mut checksum)?;
        let crc = crc32c::crc32c_append(crc32c::crc32c(&prefix), &payload);
        if crc.to_le_bytes() != checksum {
            return Err(invalid("native record checksum mismatch"));
        }
        let u16_at = |index| u16::from_le_bytes(payload[index..index + 2].try_into().unwrap());
        let u32_at =
            |index| u32::from_le_bytes(payload[index..index + 4].try_into().unwrap()) as usize;
        let u64_at = |index| u64::from_le_bytes(payload[index..index + 8].try_into().unwrap());
        let offset = u64_at(8);
        let key = u16_at(64) as usize;
        let producer = u16_at(66) as usize;
        let body = u32_at(68);
        let aux = u32_at(72);
        let seq = u64_at(76);
        if payload[0] != if body == 0 { TOMBSTONE } else { REPLACE }
            || payload[1] != REVISION
            || u16_at(2) != if producer == 0 { 0 } else { PRODUCER }
            || u32_at(4) != FIXED
            || payload[32..64] != *id
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported native record kind, revision, flags or descriptor",
            ));
        }
        if body > BODY_CAP
            || aux > BODY_CAP + AUX
            || key > NAME_CAP
            || producer > NAME_CAP
            || FIXED + key + producer + body + aux != len
            || producer == 0 && seq != 0
        {
            return Err(invalid("invalid native record fields"));
        }
        let text = |bytes: &[u8]| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| invalid("non UTF-8 identity"))
        };
        let (key, rest) = payload[FIXED..].split_at(key);
        let (producer, rest) = rest.split_at(producer);
        let (body, aux) = rest.split_at(body);
        let previous = if aux.is_empty() {
            None
        } else {
            if aux.len() <= AUX {
                return Err(invalid("invalid native preimage"));
            }
            if aux[..4] != [PREIMAGE, REVISION, 0, 0] {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "unsupported native auxiliary tag, revision or flags",
                ));
            }
            if u32::from_le_bytes(aux[4..AUX].try_into().unwrap()) as usize != aux.len() - AUX {
                return Err(invalid("invalid native preimage"));
            }
            Some(Arc::from(&aux[AUX..]))
        };
        let record = Self {
            offset,
            version: offset,
            previous_version: u64_at(16),
            ingest_ns: u64_at(24),
            key: text(key)?,
            body: (!body.is_empty()).then(|| Arc::from(body)),
            previous,
            producer: (!producer.is_empty())
                .then(|| text(producer).map(|id| (id, seq)))
                .transpose()?,
            digest: payload[84..116].try_into().unwrap(),
        };
        record.validate()?;
        Ok(record)
    }
}

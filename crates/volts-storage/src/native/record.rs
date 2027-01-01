//! Checked little-endian row and tombstone records. A separate prefix CRC
//! prevents length corruption in the middle looking like an incomplete tail.

use super::invalid;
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
            if aux.len() <= AUX
                || aux[..4] != [PREIMAGE, REVISION, 0, 0]
                || u32::from_le_bytes(aux[4..AUX].try_into().unwrap()) as usize != aux.len() - AUX
            {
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

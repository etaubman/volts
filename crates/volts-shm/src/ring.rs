//! Cache-line aligned shared-memory ring (X12).

use std::sync::atomic::{AtomicU64, Ordering};

use std::os::fd::FromRawFd;

use memmap2::{MmapMut, MmapOptions};

const CACHE_LINE: usize = 64;
const HEADER_SIZE: usize = CACHE_LINE * 2;
pub const MAX_FRAME: usize = 4096;

#[repr(C)]
struct RingHeader {
    generation: AtomicU64,
    producer_seq: AtomicU64,
    consumer_seq: AtomicU64,
    _pad: [u8; CACHE_LINE - 24],
}

pub struct ShmRing {
    mmap: MmapMut,
    capacity: usize,
    fd: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingError {
    Full,
    Empty,
    StaleGeneration,
    InvalidLength,
    Saturated,
}

impl ShmRing {
    pub fn create(capacity_frames: usize) -> std::io::Result<Self> {
        let frame_stride = MAX_FRAME + 8;
        let data_size = capacity_frames * frame_stride;
        let total = HEADER_SIZE + data_size;
        let fd = unsafe { libc::memfd_create(c"volts-shm".as_ptr(), 0) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if unsafe { libc::ftruncate(fd, total as libc::off_t) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        std::mem::forget(file);
        let mut ring = Self {
            mmap,
            capacity: capacity_frames,
            fd,
        };
        ring.header_mut().generation.store(1, Ordering::Release);
        Ok(ring)
    }

    pub fn from_fd(fd: i32, capacity_frames: usize) -> std::io::Result<Self> {
        let frame_stride = MAX_FRAME + 8;
        let total = HEADER_SIZE + capacity_frames * frame_stride;
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        std::mem::forget(file);
        Ok(Self {
            mmap,
            capacity: capacity_frames,
            fd,
        })
    }

    pub fn fd(&self) -> i32 {
        self.fd
    }

    pub fn generation(&self) -> u64 {
        self.header().generation.load(Ordering::Acquire)
    }

    pub fn bump_generation(&mut self) {
        self.header_mut().generation.fetch_add(1, Ordering::AcqRel);
        self.header_mut().producer_seq.store(0, Ordering::Release);
        self.header_mut().consumer_seq.store(0, Ordering::Release);
    }

    fn header(&self) -> &RingHeader {
        unsafe { &*(self.mmap.as_ptr() as *const RingHeader) }
    }

    fn header_mut(&mut self) -> &RingHeader {
        unsafe { &*(self.mmap.as_ptr() as *const RingHeader) }
    }

    fn data_offset(&self, slot: u64) -> usize {
        let frame_stride = MAX_FRAME + 8;
        HEADER_SIZE + (slot as usize % self.capacity) * frame_stride
    }

    pub fn push(&mut self, expected_generation: u64, payload: &[u8]) -> Result<u64, RingError> {
        if payload.len() > MAX_FRAME {
            return Err(RingError::InvalidLength);
        }
        let gen = self.generation();
        if gen != expected_generation {
            return Err(RingError::StaleGeneration);
        }
        let prod = self.header().producer_seq.load(Ordering::Acquire);
        let cons = self.header().consumer_seq.load(Ordering::Acquire);
        if prod.saturating_sub(cons) >= self.capacity as u64 {
            return Err(RingError::Saturated);
        }
        let off = self.data_offset(prod);
        let dst = &mut self.mmap[off..off + 8 + MAX_FRAME];
        dst[..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        dst[4..8].copy_from_slice(&0u32.to_le_bytes());
        dst[8..8 + payload.len()].copy_from_slice(payload);
        let seq = prod + 1;
        self.header_mut().producer_seq.store(seq, Ordering::Release);
        Ok(seq)
    }

    pub fn pop(&mut self, expected_generation: u64) -> Result<Vec<u8>, RingError> {
        let gen = self.generation();
        if gen != expected_generation {
            return Err(RingError::StaleGeneration);
        }
        let prod = self.header().producer_seq.load(Ordering::Acquire);
        let cons = self.header().consumer_seq.load(Ordering::Acquire);
        if cons >= prod {
            return Err(RingError::Empty);
        }
        let off = self.data_offset(cons);
        let src = &self.mmap[off..off + 8 + MAX_FRAME];
        let len = u32::from_le_bytes(src[..4].try_into().unwrap()) as usize;
        if len > MAX_FRAME {
            return Err(RingError::InvalidLength);
        }
        let mut out = vec![0u8; len];
        out.copy_from_slice(&src[8..8 + len]);
        self.header_mut()
            .consumer_seq
            .store(cons + 1, Ordering::Release);
        Ok(out)
    }
}

impl Drop for ShmRing {
    fn drop(&mut self) {
        if self.fd >= 0 {
            unsafe { libc::close(self.fd) };
        }
    }
}

//! Roc 0.1 value layouts and the runtime hooks every Roc app imports (`roc_alloc`, ...), written
//! from the generated glue in roc-platform-template-zig/src/roc_platform_abi.zig (64-bit only).

use std::{
    alloc::{Layout, alloc, dealloc, realloc},
    cell::Cell,
    collections::{HashMap, HashSet},
    sync::{
        Mutex,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
};

// ---------------------------------------------------------------- allocator hooks + run arenas
//
// Every Roc app linked into this binary shares these hooks. Roc gives no size on dealloc, so
// each block carries a 32-byte header: [size, align, arena id]. The arena id ties the block to
// the Roc run (one workflow fiber, or one Activity call) that allocated it, whichever thread or
// run is current when it is freed.
//
// A run's arena is "entered" only while its fiber is executing. When the run ends:
//   - normally: anything still allocated is a genuine leak (host or ABI bug) and is reported;
//   - by eviction or crash: Roc frames were discarded without running their decrefs, so the
//     leftovers are expected and are reclaimed.
// Either way the arena frees everything, so nothing outlives the run.

const HDR: usize = 32;

/// Live Roc allocations across the whole process.
static LIVE: AtomicI64 = AtomicI64::new(0);
static NEXT_ARENA: AtomicU64 = AtomicU64::new(1);
/// arena id -> addresses of live blocks it owns.
static ARENAS: Mutex<Option<HashMap<u64, HashSet<usize>>>> = Mutex::new(None);

thread_local! {
    /// Arena of the Roc run executing on this thread right now (0 = none).
    static CURRENT_ARENA: Cell<u64> = const { Cell::new(0) };
}

pub fn live_allocations() -> i64 {
    LIVE.load(Ordering::SeqCst)
}

/// Allocations made by one Roc run. Create one per run; `enter()` around every fiber resume.
pub struct Arena {
    id: u64,
    label: String,
}

impl Arena {
    pub fn new(label: impl Into<String>) -> Self {
        let id = NEXT_ARENA.fetch_add(1, Ordering::SeqCst);
        ARENAS.lock().unwrap().get_or_insert_default().insert(id, HashSet::new());
        Arena { id, label: label.into() }
    }

    /// Make this arena current on this thread until the guard drops.
    pub fn enter(&self) -> ArenaEntered {
        ArenaEntered { prev: CURRENT_ARENA.replace(self.id) }
    }

    fn live_blocks(&self) -> Vec<usize> {
        let guard = ARENAS.lock().unwrap();
        guard.as_ref().and_then(|m| m.get(&self.id)).map(|s| s.iter().copied().collect()).unwrap_or_default()
    }

    /// Free whatever this run still holds. `expected` = the run was cut short (eviction/crash),
    /// so leftovers are normal; otherwise any leftover is reported as a leak.
    pub fn finish(self, expected: bool) {
        let left = self.live_blocks();
        if !left.is_empty() {
            if expected {
                crate::debug!("{}: reclaimed {} Roc allocations from a discarded fiber", self.label, left.len());
            } else {
                crate::info!("{}: LEAK: {} Roc allocations still live at normal exit; freeing them", self.label, left.len());
            }
        }
        for p in left {
            unsafe { free_block(p as *mut u8) };
        }
        ARENAS.lock().unwrap().get_or_insert_default().remove(&self.id);
        std::mem::forget(self);
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        // Dropped without finish(): treat as cut short.
        let a = Arena { id: self.id, label: std::mem::take(&mut self.label) };
        a.finish(true);
    }
}

pub struct ArenaEntered {
    prev: u64,
}
impl Drop for ArenaEntered {
    fn drop(&mut self) {
        CURRENT_ARENA.set(self.prev);
    }
}

unsafe fn header(p: *mut u8) -> (usize, usize, u64) {
    unsafe { (*(p.sub(8) as *const usize), *(p.sub(16) as *const usize), *(p.sub(24) as *const u64)) }
}

/// Free a block and forget it in its arena.
unsafe fn free_block(p: *mut u8) {
    unsafe {
        let (n, a, arena) = header(p);
        if arena != 0 {
            if let Some(s) = ARENAS.lock().unwrap().get_or_insert_default().get_mut(&arena) {
                s.remove(&(p as usize));
            }
        }
        dealloc(p.sub(a), Layout::from_size_align(n + a, a).unwrap());
        LIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_alloc(n: usize, align: usize) -> *mut u8 {
    let a = align.max(HDR);
    let arena = CURRENT_ARENA.get();
    unsafe {
        let base = alloc(Layout::from_size_align(n + a, a).unwrap());
        assert!(!base.is_null(), "roc_alloc: out of memory");
        let p = base.add(a);
        *(p.sub(8) as *mut usize) = n;
        *(p.sub(16) as *mut usize) = a;
        *(p.sub(24) as *mut u64) = arena;
        if arena != 0 {
            if let Some(s) = ARENAS.lock().unwrap().get_or_insert_default().get_mut(&arena) {
                s.insert(p as usize);
            }
        }
        LIVE.fetch_add(1, Ordering::SeqCst);
        p
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_dealloc(p: *mut u8, _align: usize) {
    unsafe { free_block(p) }
}

#[unsafe(no_mangle)]
extern "C" fn roc_realloc(p: *mut u8, new_n: usize, _align: usize) -> *mut u8 {
    unsafe {
        let (n, a, arena) = header(p);
        let base = realloc(p.sub(a), Layout::from_size_align(n + a, a).unwrap(), new_n + a);
        assert!(!base.is_null(), "roc_realloc: out of memory");
        let q = base.add(a);
        *(q.sub(8) as *mut usize) = new_n;
        if arena != 0 && q != p {
            if let Some(s) = ARENAS.lock().unwrap().get_or_insert_default().get_mut(&arena) {
                s.remove(&(p as usize));
                s.insert(q as usize);
            }
        }
        q
    }
}

pub fn bytes_to_string(b: *const u8, n: usize) -> String {
    unsafe { String::from_utf8_lossy(std::slice::from_raw_parts(b, n)).into_owned() }
}

#[unsafe(no_mangle)]
extern "C" fn roc_dbg(b: *const u8, n: usize) {
    crate::info!("[dbg] {}", bytes_to_string(b, n));
}

#[unsafe(no_mangle)]
extern "C" fn roc_expect_failed(b: *const u8, n: usize) {
    crate::info!("[expect failed] {}", bytes_to_string(b, n));
}

/// Decrement a refcount stored 8 bytes before `data`; free when it hits zero.
/// rc == 0 marks static (read-only) data. Refcounts are non-atomic in Roc's single-thread mode.
unsafe fn decref_at(data: *mut u8) {
    unsafe {
        let rc = data.sub(8) as *mut isize;
        match *rc {
            0 => {}
            1 => roc_dealloc(data.sub(8), 8),
            _ => *rc -= 1,
        }
    }
}

// ---------------------------------------------------------------- Str

/// `Str`: { bytes, capacity_or_alloc_ptr, length }. Small strings (< 24 bytes) are inline,
/// flagged by the top bit of `length`, with the length in byte 23.
#[repr(C)]
pub struct RocStr {
    bytes: *mut u8,
    cap_or_alloc: usize,
    len: usize,
}

impl RocStr {
    fn is_small(&self) -> bool {
        (self.len as isize) < 0
    }

    pub fn as_str(&self) -> &str {
        let (p, n) = if self.is_small() {
            let p = self as *const _ as *const u8;
            (p, unsafe { *p.add(23) } as usize ^ 0x80)
        } else {
            (self.bytes as *const u8, self.len)
        };
        std::str::from_utf8(unsafe { std::slice::from_raw_parts(p, n) }).expect("Roc Str is UTF-8")
    }

    /// A new Roc-owned string (refcount 1), to hand to Roc.
    pub fn new(s: &str) -> Self {
        if s.len() < 24 {
            let mut r = RocStr { bytes: std::ptr::null_mut(), cap_or_alloc: 0, len: 0 };
            let p = &mut r as *mut RocStr as *mut u8;
            unsafe {
                std::ptr::copy_nonoverlapping(s.as_ptr(), p, s.len());
                *p.add(23) = s.len() as u8 | 0x80;
            }
            r
        } else {
            let base = roc_alloc(8 + s.len(), 8);
            unsafe {
                *(base as *mut isize) = 1;
                let data = base.add(8);
                std::ptr::copy_nonoverlapping(s.as_ptr(), data, s.len());
                RocStr { bytes: data, cap_or_alloc: s.len() << 1, len: s.len() }
            }
        }
    }

    /// Copy out and release a string Roc handed us (hosted args and return values are owned).
    pub fn into_string(self) -> String {
        let s = self.as_str().to_owned();
        drop(self);
        s
    }
}

impl Drop for RocStr {
    fn drop(&mut self) {
        if self.is_small() {
            return;
        }
        let data = if self.cap_or_alloc & 1 == 1 {
            (self.cap_or_alloc & !1) as *mut u8 // seamless slice: alloc ptr in cap field
        } else {
            self.bytes
        };
        if !data.is_null() {
            unsafe { decref_at(data) }
        }
    }
}

// ---------------------------------------------------------------- List(U64)

/// `List(a)`: { elements_ptr, length, capacity_or_alloc_ptr }. Note the order differs from Str.
#[repr(C)]
pub struct RocListU64 {
    elems: *mut u64,
    len: usize,
    cap_or_alloc: usize,
}

impl RocListU64 {
    pub fn to_vec(&self) -> Vec<u64> {
        if self.elems.is_null() {
            return vec![];
        }
        unsafe { std::slice::from_raw_parts(self.elems, self.len) }.to_vec()
    }
}

impl Drop for RocListU64 {
    fn drop(&mut self) {
        let data = if self.cap_or_alloc & 1 == 1 {
            (self.cap_or_alloc & !1) as *mut u8
        } else {
            self.elems as *mut u8
        };
        if !data.is_null() {
            unsafe { decref_at(data) }
        }
    }
}

// ---------------------------------------------------------------- Try(Str, [ActivityErr(Str)])

/// Tag union: 24-byte payload then a u8 tag at offset 24 (tags sorted: Err = 0, Ok = 1).
/// A single-tag error union like [ActivityErr(Str)] is laid out as its payload.
#[repr(C)]
pub struct RocTryStr {
    payload: RocStr,
    tag: u8,
}

impl RocTryStr {
    pub fn from_result(r: Result<String, String>) -> Self {
        match r {
            Ok(s) => RocTryStr { payload: RocStr::new(&s), tag: 1 },
            Err(e) => RocTryStr { payload: RocStr::new(&e), tag: 0 },
        }
    }

    /// Copy out and release a result Roc handed us.
    pub fn into_result(self) -> Result<String, String> {
        let RocTryStr { payload, tag } = self;
        let s = payload.into_string();
        if tag == 1 { Ok(s) } else { Err(s) }
    }
}

const _: () = assert!(std::mem::size_of::<RocStr>() == 24);
const _: () = assert!(std::mem::size_of::<RocListU64>() == 24);
const _: () = assert!(std::mem::size_of::<RocTryStr>() == 32);
const _: () = assert!(std::mem::offset_of!(RocTryStr, tag) == 24);

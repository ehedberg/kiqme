//! Process-wide live global-allocator bytes and OS resident memory.
//! No allocation, logging or locking is allowed inside the allocator callbacks.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
};

struct TrackedSystem {
    current: AtomicUsize,
    peak: AtomicUsize,
}
impl TrackedSystem {
    const fn new() -> Self {
        Self {
            current: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
    fn add(&self, bytes: usize) {
        let current = self.current.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(current, Ordering::Relaxed);
    }
    // SAFETY: ptr must be a live non-null allocation returned by System, with
    // the matching Layout. Native size queries only inspect allocator metadata.
    unsafe fn size(ptr: *mut u8, layout: Layout) -> usize {
        #[cfg(all(target_os = "linux", any(target_env = "gnu", target_env = "musl")))]
        {
            let _ = layout;
            unsafe { libc::malloc_usable_size(ptr.cast()) }
        }
        #[cfg(target_vendor = "apple")]
        {
            let _ = layout;
            unsafe { libc::malloc_size(ptr.cast()) }
        }
        #[cfg(not(any(
            all(target_os = "linux", any(target_env = "gnu", target_env = "musl")),
            target_vendor = "apple"
        )))]
        {
            let _ = ptr;
            layout.size()
        }
    }
}
// SAFETY: all memory operations delegate to System with their original layouts.
// Counters use only atomics, never allocate, and never unwind or re-enter allocation.
unsafe impl GlobalAlloc for TrackedSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: upheld by the GlobalAlloc caller.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            self.add(unsafe { Self::size(ptr, layout) });
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: upheld by the GlobalAlloc caller; System preserves zeroing.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            self.add(unsafe { Self::size(ptr, layout) });
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: query before freeing the live System allocation.
        let bytes = unsafe { Self::size(ptr, layout) };
        self.current.fetch_sub(bytes, Ordering::Relaxed);
        unsafe {
            System.dealloc(ptr, layout);
        }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: query while ptr is still valid; realloc may invalidate it.
        let before = unsafe { Self::size(ptr, layout) };
        let next = unsafe { System.realloc(ptr, layout, new_size) };
        if !next.is_null() {
            // SAFETY: nonzero new_size and alignment are guaranteed by caller.
            let next_layout =
                unsafe { Layout::from_size_align_unchecked(new_size, layout.align()) };
            let after = unsafe { Self::size(next, next_layout) };
            if after >= before {
                self.add(after - before);
            } else {
                self.current.fetch_sub(before - after, Ordering::Relaxed);
            }
        }
        // A failed realloc leaves the old allocation and accounting intact.
        next
    }
}
#[global_allocator]
static ALLOCATOR: TrackedSystem = TrackedSystem::new();

pub(crate) struct Snapshot {
    pub allocated: usize,
    pub peak: usize,
    pub resident: Option<(u64, u64)>,
}
pub(crate) const MEASUREMENT: &str = if cfg!(any(
    all(
        target_os = "linux",
        any(target_env = "gnu", target_env = "musl")
    ),
    target_vendor = "apple"
)) {
    "global_allocator_usable_bytes"
} else {
    "global_allocator_requested_bytes"
};

pub(crate) fn snapshot() -> Snapshot {
    let allocated = ALLOCATOR.current.load(Ordering::Relaxed);
    Snapshot {
        allocated,
        peak: ALLOCATOR.peak.load(Ordering::Relaxed).max(allocated),
        resident: resident(),
    }
}
#[cfg(target_os = "linux")]
fn resident() -> Option<(u64, u64)> {
    // VmHWM is maintained by the kernel, including periods between reads.
    parse_status(&std::fs::read_to_string("/proc/self/status").ok()?)
}
#[cfg(target_os = "linux")]
fn parse_status(status: &str) -> Option<(u64, u64)> {
    let value = |key| -> Option<u64> {
        let mut words = status
            .lines()
            .find_map(|line| line.strip_prefix(key))?
            .split_ascii_whitespace();
        let kib = words.next()?.parse::<u64>().ok()?;
        (words.next()? == "kB").then_some(())?;
        kib.checked_mul(1024)
    };
    let current = value("VmRSS:")?;
    Some((current, value("VmHWM:")?.max(current)))
}
#[cfg(target_vendor = "apple")]
fn resident() -> Option<(u64, u64)> {
    let mut info = std::mem::MaybeUninit::<libc::mach_task_basic_info>::uninit();
    let mut count = libc::MACH_TASK_BASIC_INFO_COUNT;
    // SAFETY: info has the layout and capacity required by MACH_TASK_BASIC_INFO;
    // read it only when task_info reports success.
    let result = unsafe {
        libc::task_info(
            mach2::traps::mach_task_self(),
            libc::MACH_TASK_BASIC_INFO,
            info.as_mut_ptr().cast(),
            &mut count,
        )
    };
    if result != libc::KERN_SUCCESS || count < libc::MACH_TASK_BASIC_INFO_COUNT {
        return None;
    }
    let info = unsafe { info.assume_init() };
    Some((
        info.resident_size,
        info.resident_size_max.max(info.resident_size),
    ))
}
#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
fn resident() -> Option<(u64, u64)> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn allocation_lifecycle_retains_peak_without_observation() {
        let allocator = TrackedSystem::new();
        // Local allocator counters isolate the assertions from parallel tests.
        unsafe {
            let small = Layout::from_size_align(17, 64).unwrap();
            let ptr = allocator.alloc_zeroed(small);
            assert!(!ptr.is_null());
            assert_eq!(ptr as usize % 64, 0);
            assert!((0..17).all(|i| ptr.add(i).read() == 0));
            let ptr = allocator.realloc(ptr, small, 4096);
            assert!(!ptr.is_null());
            let large = Layout::from_size_align(4096, 64).unwrap();
            let ptr = allocator.realloc(ptr, large, 8);
            assert!(!ptr.is_null());
            allocator.dealloc(ptr, Layout::from_size_align(8, 64).unwrap());
        }
        assert_eq!(allocator.current.load(Ordering::Relaxed), 0);
        assert!(allocator.peak.load(Ordering::Relaxed) >= 4096);
    }
    #[test]
    fn concurrent_allocation_and_reallocation_balance() {
        let allocator = std::sync::Arc::new(TrackedSystem::new());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let allocator = allocator.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        // SAFETY: every operation uses its matching layout, with no
                        // shared pointers, and every successful allocation is freed.
                        unsafe {
                            let layout = Layout::from_size_align(31, 8).unwrap();
                            let ptr = allocator.alloc(layout);
                            assert!(!ptr.is_null());
                            let next = allocator.realloc(ptr, layout, 1024);
                            assert!(!next.is_null());
                            allocator.dealloc(next, Layout::from_size_align(1024, 8).unwrap());
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(allocator.current.load(Ordering::Relaxed), 0);
        assert!(allocator.peak.load(Ordering::Relaxed) >= 1024);
    }
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn failed_reallocation_preserves_old_allocation_and_counters() {
        let allocator = TrackedSystem::new();
        // SAFETY: the requested size fits Layout but exceeds Linux's virtual
        // address space. On failure the original allocation remains live.
        unsafe {
            let layout = Layout::from_size_align(32, 8).unwrap();
            let ptr = allocator.alloc(layout);
            assert!(!ptr.is_null());
            ptr.write(42);
            let before = allocator.current.load(Ordering::Relaxed);
            let next = allocator.realloc(ptr, layout, isize::MAX as usize - 4095);
            assert!(next.is_null());
            assert_eq!(allocator.current.load(Ordering::Relaxed), before);
            assert_eq!(allocator.peak.load(Ordering::Relaxed), before);
            assert_eq!(ptr.read(), 42);
            allocator.dealloc(ptr, layout);
        }
        assert_eq!(allocator.current.load(Ordering::Relaxed), 0);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn linux_rss_units_and_unavailable_values() {
        assert_eq!(
            parse_status("VmRSS:\t12 kB\nVmHWM:\t45 kB\n"),
            Some((12 * 1024, 45 * 1024))
        );
        assert_eq!(parse_status("VmRSS: 12 bytes\nVmHWM: 45 kB\n"), None);
        assert_eq!(parse_status("VmRSS: 12 kB\n"), None);
        assert_eq!(
            parse_status("VmRSS: 18446744073709551615 kB\nVmHWM: 45 kB\n"),
            None
        );
    }
}

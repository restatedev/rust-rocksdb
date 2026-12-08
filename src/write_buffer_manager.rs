use crate::cache::Cache;
use crate::ffi;
use libc::{c_int, size_t};
use std::ptr::NonNull;
use std::sync::Arc;

/// Selects which mutable memtable a [`WriteBufferManager`] flushes when the memtables it
/// tracks exceed its limit.
///
/// The policy belongs to the manager, not to the options of the DBs that share it, so it is
/// not written to their OPTIONS files and can be changed at runtime with
/// [`WriteBufferManager::set_flush_policy`]. In a DB with
/// [atomic flush](crate::Options::set_atomic_flush) enabled, the policy does not pick a
/// column family: atomic flush flushes them together.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde1", derive(serde::Serialize, serde::Deserialize))]
pub enum WriteBufferFlushPolicy {
    /// Flush the oldest mutable memtable; this is the historical default.
    ///
    /// The flush happens in the DB whose write found the manager over its limit.
    #[default]
    Oldest = ffi::rocksdb_write_buffer_manager_flush_policy_oldest as isize,
    /// Flush the largest mutable memtable in the current DB.
    ///
    /// As with `Oldest`, the current DB is the one whose write found the manager over its
    /// limit.
    Largest = ffi::rocksdb_write_buffer_manager_flush_policy_largest as isize,
    /// Flush the DB that would reclaim the most memory among all sharing this manager, and
    /// within it its largest column family.
    ///
    /// The manager tracks the memtable memory of every DB that shares it and picks the DB
    /// itself, so the flush can land on a DB other than the one being written to.
    LargestAcrossDbs = ffi::rocksdb_write_buffer_manager_flush_policy_largest_across_dbs as isize,
}

impl WriteBufferFlushPolicy {
    /// Decodes a raw `rocksdb::WriteBufferFlushPolicy` as the C API reports it.
    ///
    /// This covers every policy RocksDB defines today, so `None` only means a future release
    /// added one.
    pub(crate) fn try_from_raw(raw: c_int) -> Option<Self> {
        match raw {
            n if n == Self::Oldest as c_int => Some(Self::Oldest),
            n if n == Self::Largest as c_int => Some(Self::Largest),
            n if n == Self::LargestAcrossDbs as c_int => Some(Self::LargestAcrossDbs),
            _ => None,
        }
    }
}

pub(crate) struct WriteBufferManagerWrapper {
    pub(crate) inner: NonNull<ffi::rocksdb_write_buffer_manager_t>,
}

unsafe impl Send for WriteBufferManagerWrapper {}
unsafe impl Sync for WriteBufferManagerWrapper {}

impl Drop for WriteBufferManagerWrapper {
    fn drop(&mut self) {
        unsafe {
            ffi::rocksdb_write_buffer_manager_destroy(self.inner.as_ptr());
        }
    }
}

#[derive(Clone)]
pub struct WriteBufferManager(pub(crate) Arc<WriteBufferManagerWrapper>);

impl WriteBufferManager {
    /// <https://github.com/facebook/rocksdb/wiki/Write-Buffer-Manager>
    /// Write buffer manager helps users control the total memory used by memtables across multiple column families and/or DB instances.
    /// Users can enable this control by 2 ways:
    ///
    /// 1- Limit the total memtable usage across multiple column families and DBs under a threshold.
    /// 2- Cost the memtable memory usage to block cache so that memory of RocksDB can be capped by the single limit.
    /// The usage of a write buffer manager is similar to rate_limiter and sst_file_manager.
    /// Users can create one write buffer manager object and pass it to all the options of column families or DBs whose memtable size they want to be controlled by this object.
    ///
    /// A memory limit is given when creating the write buffer manager object. RocksDB will try to limit the total memory to under this limit.
    ///
    /// a flush will be triggered on one column family of the DB you are inserting to,
    ///
    /// If mutable memtable size exceeds about 90% of the limit,
    /// If the total memory is over the limit, more aggressive flush may also be triggered only if the mutable memtable size also exceeds 50% of the limit.
    /// Both checks are needed because if already more than half memory is being flushed, triggering more flush may not help.
    ///
    /// The total memory is counted as total memory allocated in the arena, even if some of that may not yet be used by memtable.
    ///
    /// buffer_size: the memory limit in bytes.
    /// allow_stall: If set true, it will enable stalling of all writers when memory usage exceeds buffer_size (soft limit).
    ///             It will wait for flush to complete and memory usage to drop down
    pub fn new_write_buffer_manager(buffer_size: size_t, allow_stall: bool) -> Self {
        let inner = NonNull::new(unsafe {
            ffi::rocksdb_write_buffer_manager_create(buffer_size, allow_stall)
        })
        .unwrap();
        WriteBufferManager(Arc::new(WriteBufferManagerWrapper { inner }))
    }

    /// Users can set up RocksDB to cost memory used by memtables to block cache.
    /// This can happen no matter whether you enable memtable memory limit or not.
    /// This option is added to manage memory (memtables + block cache) under a single limit.
    ///
    /// buffer_size: the memory limit in bytes.
    /// allow_stall: If set true, it will enable stalling of all writers when memory usage exceeds buffer_size (soft limit).
    ///             It will wait for flush to complete and memory usage to drop down
    /// cache: the block cache instance
    pub fn new_write_buffer_manager_with_cache(
        buffer_size: size_t,
        allow_stall: bool,
        cache: Cache,
    ) -> Self {
        let inner = NonNull::new(unsafe {
            ffi::rocksdb_write_buffer_manager_create_with_cache(
                buffer_size,
                cache.0.inner.as_ptr(),
                allow_stall,
            )
        })
        .unwrap();
        WriteBufferManager(Arc::new(WriteBufferManagerWrapper { inner }))
    }

    /// Like [`Self::new_write_buffer_manager`], but flushes the memtable that `flush_policy`
    /// selects instead of the oldest one when memory usage exceeds the limit.
    ///
    /// buffer_size: the memory limit in bytes.
    /// allow_stall: If set true, it will enable stalling of all writers when memory usage exceeds buffer_size (soft limit).
    ///             It will wait for flush to complete and memory usage to drop down
    /// flush_policy: which memtable to flush, see [`WriteBufferFlushPolicy`].
    pub fn new_write_buffer_manager_with_policy(
        buffer_size: size_t,
        allow_stall: bool,
        flush_policy: WriteBufferFlushPolicy,
    ) -> Self {
        let inner = NonNull::new(unsafe {
            ffi::rocksdb_write_buffer_manager_create_with_policy(
                buffer_size,
                allow_stall,
                flush_policy as c_int,
            )
        })
        // Null only for a policy the C API does not know, which the enum rules out.
        .unwrap();
        WriteBufferManager(Arc::new(WriteBufferManagerWrapper { inner }))
    }

    /// Like [`Self::new_write_buffer_manager_with_cache`], but flushes the memtable that
    /// `flush_policy` selects instead of the oldest one when memory usage exceeds the limit.
    ///
    /// buffer_size: the memory limit in bytes.
    /// allow_stall: If set true, it will enable stalling of all writers when memory usage exceeds buffer_size (soft limit).
    ///             It will wait for flush to complete and memory usage to drop down
    /// cache: the block cache instance
    /// flush_policy: which memtable to flush, see [`WriteBufferFlushPolicy`].
    pub fn new_write_buffer_manager_with_cache_and_policy(
        buffer_size: size_t,
        allow_stall: bool,
        cache: Cache,
        flush_policy: WriteBufferFlushPolicy,
    ) -> Self {
        let inner = NonNull::new(unsafe {
            ffi::rocksdb_write_buffer_manager_create_with_cache_and_policy(
                buffer_size,
                cache.0.inner.as_ptr(),
                allow_stall,
                flush_policy as c_int,
            )
        })
        // Null only for a policy the C API does not know, which the enum rules out.
        .unwrap();
        WriteBufferManager(Arc::new(WriteBufferManagerWrapper { inner }))
    }

    /// Returns the WriteBufferManager memory usage in bytes.
    pub fn get_usage(&self) -> usize {
        unsafe { ffi::rocksdb_write_buffer_manager_memory_usage(self.0.inner.as_ptr()) }
    }

    /// Returns the memory used by active memtables in bytes.
    pub fn get_mutable_memtable_memory_usage(&self) -> usize {
        unsafe {
            ffi::rocksdb_write_buffer_manager_mutable_memtable_memory_usage(self.0.inner.as_ptr())
        }
    }

    /// Returns the cache capacity reserved by dummy entries in bytes.
    ///
    /// This returns zero when the manager was created without a cache.
    pub fn get_dummy_entries_in_cache_usage(&self) -> usize {
        unsafe {
            ffi::rocksdb_write_buffer_manager_dummy_entries_in_cache_usage(self.0.inner.as_ptr())
        }
    }

    /// Returns whether memtable memory is accounted against a cache.
    pub fn cost_to_cache(&self) -> bool {
        unsafe { ffi::rocksdb_write_buffer_manager_cost_to_cache(self.0.inner.as_ptr()) }
    }

    /// Returns the current buffer size in bytes.
    pub fn get_buffer_size(&self) -> usize {
        unsafe { ffi::rocksdb_write_buffer_manager_buffer_size(self.0.inner.as_ptr()) }
    }

    /// Set the buffer size in bytes.
    pub fn set_buffer_size(&self, new_size: usize) {
        unsafe {
            ffi::rocksdb_write_buffer_manager_set_buffer_size(self.0.inner.as_ptr(), new_size);
        }
    }

    /// Returns if WriteBufferManager is enabled.
    pub fn enabled(&self) -> bool {
        unsafe { ffi::rocksdb_write_buffer_manager_enabled(self.0.inner.as_ptr()) }
    }

    /// set the allow_stall flag.
    pub fn set_allow_stall(&self, allow_stall: bool) {
        unsafe {
            ffi::rocksdb_write_buffer_manager_set_allow_stall(self.0.inner.as_ptr(), allow_stall);
        }
    }

    /// Returns the policy used for flushes this manager triggers.
    ///
    /// `None` only if RocksDB reports a policy this crate does not know, which needs a
    /// RocksDB release that adds one.
    pub fn flush_policy(&self) -> Option<WriteBufferFlushPolicy> {
        let raw = unsafe { ffi::rocksdb_write_buffer_manager_flush_policy(self.0.inner.as_ptr()) };
        WriteBufferFlushPolicy::try_from_raw(raw)
    }

    /// Sets the policy used for flushes this manager triggers from now on.
    ///
    /// The change applies to every DB sharing this manager, including ones already open.
    pub fn set_flush_policy(&self, flush_policy: WriteBufferFlushPolicy) {
        unsafe {
            ffi::rocksdb_write_buffer_manager_set_flush_policy(
                self.0.inner.as_ptr(),
                flush_policy as c_int,
            );
        }
    }
}

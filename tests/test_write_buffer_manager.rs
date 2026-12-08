// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod util;

use rust_rocksdb::{
    Cache, ColumnFamilyDescriptor, DB, Options, WriteBufferFlushPolicy, WriteBufferManager,
};
use util::DBPath;

const POLICIES: [WriteBufferFlushPolicy; 3] = [
    WriteBufferFlushPolicy::Oldest,
    WriteBufferFlushPolicy::Largest,
    WriteBufferFlushPolicy::LargestAcrossDbs,
];

#[test]
fn write_buffer_manager_defaults_to_flushing_the_oldest_memtable() {
    assert_eq!(
        WriteBufferFlushPolicy::default(),
        WriteBufferFlushPolicy::Oldest
    );

    let manager = WriteBufferManager::new_write_buffer_manager(4 * 1024 * 1024, false);
    assert_eq!(manager.flush_policy(), Some(WriteBufferFlushPolicy::Oldest));

    let manager = WriteBufferManager::new_write_buffer_manager_with_cache(
        4 * 1024 * 1024,
        false,
        Cache::new_lru_cache(8 * 1024 * 1024),
    );
    assert_eq!(manager.flush_policy(), Some(WriteBufferFlushPolicy::Oldest));
}

#[test]
fn write_buffer_manager_is_created_with_each_flush_policy() {
    for policy in POLICIES {
        let manager =
            WriteBufferManager::new_write_buffer_manager_with_policy(4 * 1024 * 1024, true, policy);
        assert_eq!(manager.flush_policy(), Some(policy));
        assert_eq!(manager.get_buffer_size(), 4 * 1024 * 1024);
        assert!(manager.enabled());
        assert!(!manager.cost_to_cache());

        let manager = WriteBufferManager::new_write_buffer_manager_with_cache_and_policy(
            4 * 1024 * 1024,
            false,
            Cache::new_lru_cache(8 * 1024 * 1024),
            policy,
        );
        assert_eq!(manager.flush_policy(), Some(policy));
        assert_eq!(manager.get_buffer_size(), 4 * 1024 * 1024);
        assert!(manager.cost_to_cache());
    }
}

#[test]
fn write_buffer_manager_flush_policy_changes_at_runtime() {
    let manager = WriteBufferManager::new_write_buffer_manager(4 * 1024 * 1024, false);
    // Every transition, including setting the current policy again.
    for from in POLICIES {
        for to in POLICIES {
            manager.set_flush_policy(from);
            assert_eq!(manager.flush_policy(), Some(from));
            manager.set_flush_policy(to);
            assert_eq!(manager.flush_policy(), Some(to), "{from:?} -> {to:?}");
        }
    }

    // Clones share the manager, so a change through one is seen by the others.
    let clone = manager.clone();
    clone.set_flush_policy(WriteBufferFlushPolicy::Largest);
    assert_eq!(
        manager.flush_policy(),
        Some(WriteBufferFlushPolicy::Largest)
    );
}

/// Two DBs share a small manager that flushes the largest memtable across DBs and stalls
/// writers at its limit. Writing twice the limit has to flush without wedging either DB, and
/// every write stays readable.
#[test]
fn dbs_sharing_a_largest_across_dbs_manager_flush_and_read_back() {
    const BUFFER_SIZE: usize = 8 * 1024 * 1024;
    const VALUE_SIZE: usize = 16 * 1024;
    // 4 MiB per column family, 16 MiB across the four.
    const KEYS_PER_CF: usize = 256;

    let manager = WriteBufferManager::new_write_buffer_manager_with_policy(
        BUFFER_SIZE,
        true,
        WriteBufferFlushPolicy::LargestAcrossDbs,
    );

    let open = |path: &DBPath| {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        opts.set_write_buffer_manager(&manager);
        DB::open_cf_descriptors(
            &opts,
            path,
            vec![
                ColumnFamilyDescriptor::new("cf1", Options::default()),
                ColumnFamilyDescriptor::new("cf2", Options::default()),
            ],
        )
        .unwrap()
    };
    let path1 = DBPath::new("_rust_rocksdb_wbm_largest_across_dbs_1");
    let path2 = DBPath::new("_rust_rocksdb_wbm_largest_across_dbs_2");
    let db1 = open(&path1);
    let db2 = open(&path2);
    let dbs = [(1u8, &db1), (2u8, &db2)];
    let cfs = [(1u8, "cf1"), (2u8, "cf2")];

    let value = |db: u8, cf: u8, i: usize| {
        let mut v = vec![db ^ cf; VALUE_SIZE];
        v[..8].copy_from_slice(&(i as u64).to_le_bytes());
        v
    };
    for i in 0..KEYS_PER_CF {
        let key = format!("key{i:05}");
        for (db_id, db) in dbs {
            for (cf_id, name) in cfs {
                let cf = db.cf_handle(name).unwrap();
                db.put_cf(&cf, &key, value(db_id, cf_id, i)).unwrap();
            }
        }
    }

    // No column family got near the default 64 MiB write buffer, so any SST file comes from a
    // flush the manager triggered. Writers stall at the limit until flushes free memory, and
    // twice the limit was written, so some flush has finished by now.
    let sst_files = db1.live_files().unwrap().len() + db2.live_files().unwrap().len();
    assert!(sst_files > 0, "the manager triggered no flush");
    assert_eq!(
        manager.flush_policy(),
        Some(WriteBufferFlushPolicy::LargestAcrossDbs)
    );

    for (db_id, db) in dbs {
        for (cf_id, name) in cfs {
            let cf = db.cf_handle(name).unwrap();
            for i in 0..KEYS_PER_CF {
                let key = format!("key{i:05}");
                assert_eq!(
                    db.get_cf(&cf, &key).unwrap().as_deref(),
                    Some(value(db_id, cf_id, i).as_slice()),
                    "db{db_id}/{name}/{key}"
                );
            }
        }
    }
}

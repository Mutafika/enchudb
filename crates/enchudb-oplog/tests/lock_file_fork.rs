//! #1141: fork した子が `LockFile` の写しを落としても、 親の lock は残る。
//!
//! この binary には試験を 1 本だけ置く: fork は process の全部の fd を写すので、 隣で走る lock の試験を落としうる。
#![cfg(unix)]

use enchudb_oplog::filelock::{LockFile, LockOutcome, exclusive_held, lock_exclusive};

#[test]
fn dropping_a_copy_in_a_forked_child_keeps_the_parents_lock() {
    let path = std::env::temp_dir().join(format!("enchudb-lock-file-fork-{}", std::process::id()));
    let held = LockFile::new(std::fs::File::create(&path).unwrap());
    let other = std::fs::File::open(&path).unwrap();
    assert_eq!(lock_exclusive(&held).unwrap(), LockOutcome::Locked);
    // SAFETY: 子は lock file を落として終わるだけ (確保も panic もしない。 他の thread の lock を写している)
    let child = unsafe { libc::fork() };
    if child == 0 {
        drop(held);
        unsafe { libc::_exit(0) };
    }
    assert!(child > 0, "fork できない");
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
    assert_eq!(status, 0);
    assert_eq!(exclusive_held(&other).unwrap(), Some(true), "子が親の lock を外した");
    drop(held);
    assert_eq!(exclusive_held(&other).unwrap(), Some(false), "親が落とせば外れる");
    let _ = std::fs::remove_file(&path);
}

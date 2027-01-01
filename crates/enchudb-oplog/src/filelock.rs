//! file advisory lock の platform 吸収 (#280)。
//!
//! `std::fs::File::lock` (Rust 1.89 安定化) は unix で `flock(2)`、 Windows で
//! `LockFileEx` に落ちる。 ただし **std は対応 target を列挙で持っており、
//! そこに載っていない platform では `ErrorKind::Unsupported`** を返す
//! ("lock() not supported")。 `target_os = "android"` (bionic) がこれに当たる。
//!
//! bionic 側に flock が無いわけではない — NDK の `sys/file.h` は API level の
//! 制約無しに `int flock(int, int)` を宣言している。 std の列挙漏れなので、
//! `Unsupported` の時だけ libc の flock を直接呼べば、 他 platform と **完全に
//! 同じ意味論** (open file description 単位 / blocking / close で解放) のまま
//! 塞げる。
//!
//! fcntl の record lock (`F_SETLKW`) は代替にならない:
//! - 同じ file への **別 fd を close しただけで、 そのプロセスの lock が全部消える**
//! - **同一プロセス内では常に成功する** (排他にならない)
//! - 32bit target では `flock64` 構造体が要る (OFD lock も同様)
//!
//! 呼び出し側 (engine の writer lock、 WAL の append guard) は flock の意味論を
//! 前提に書かれているので、 ここは flock で揃える。

use std::fs::File;
use std::io;

/// `lock_exclusive` の結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockOutcome {
    /// 排他を取れた。 別プロセスは解放まで待たされる。
    Locked,
    /// **この file system は advisory lock を持たない** (一部の FUSE /
    /// ネットワーク FS)。 caller は排他なしで続行するか、 自分で失敗させるかを
    /// 選ぶ。 ここでエラーにすると platform / FS ごと使えなくなるため、
    /// 「取れなかった」 を成功側で返す。
    Unsupported,
}

/// 排他 advisory lock を取る。 他プロセスが保持中は **取れるまで block** する。
/// fd を close すれば解放される (guard を明示的に外す場合は [`unlock`])。
pub fn lock_exclusive(f: &File) -> io::Result<LockOutcome> {
    match f.lock() {
        Ok(()) => Ok(LockOutcome::Locked),
        // std が flock を持たない target (Android/bionic) だけ libc に落とす。
        Err(e) if e.kind() == io::ErrorKind::Unsupported => fallback_lock_exclusive(f),
        Err(e) => Err(e),
    }
}

/// 排他 advisory lock を **block せずに**試す (#323)。 取れたら `Ok(true)` (fd を close するか
/// [`unlock`] で解放)。 他プロセスが保持中なら `Ok(false)`。 lock を持たない FS も `Ok(false)` —
/// 「誰も持っていない」 と言い切れないので、 取れなかった側に倒す。
pub fn try_lock_exclusive(f: &File) -> io::Result<bool> {
    match f.try_lock() {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(std::fs::TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => fallback_try_lock(f),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

/// [`try_lock_exclusive`] の、 lock を持たない FS を分けて返す版 (#437)。 取れたら `Some(Locked)`、 他が保持中なら
/// `None`、 この FS が lock を持たなければ `Some(Unsupported)` ([`lock_exclusive`] と同じく、 排他なしで続けるかは
/// 呼び側が決める)。 engine の create は待たずに排他を取りたいが、 lock を持たない FS でも作れなければならない。
pub fn try_lock_exclusive_outcome(f: &File) -> io::Result<Option<LockOutcome>> {
    match f.try_lock() {
        Ok(()) => Ok(Some(LockOutcome::Locked)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => fallback_try_lock_outcome(f),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

/// 排他 lock を誰か (別の open file description) が持っているかを、 lock を持ち続けずに見る (#395)。 共有 lock を
/// block せずに試し、 取れたらすぐ外す。 `Some(true)` = 持っている、 `Some(false)` = 持っていない、 `None` = この FS は
/// lock を持たない (分からない)。 `f` は読み取りだけで開いた file でよい。
pub fn exclusive_held(f: &File) -> io::Result<Option<bool>> {
    match f.try_lock_shared() {
        Ok(()) => {
            unlock(f)?;
            Ok(Some(false))
        }
        Err(std::fs::TryLockError::WouldBlock) => Ok(Some(true)),
        Err(std::fs::TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => fallback_exclusive_held(f),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

/// advisory lock を取る file。 落とす時に [`unlock`] してから閉じる (#1141)。
///
/// lock は open file description に付き、 fd の写しが全部閉じるまで残る。 別の thread が子 process を起こすと、 子は exec まで
/// (exec しない fork は終わるまで) 親の fd の写しを持つので、 close だけに任せると、 閉じた後も lock が残って見える。
///
/// 明示の unlock は写しの側からも効く。 fork した子がこれを落とした時に親の lock を外さないよう、 作った process でだけ外す。
#[derive(Debug)]
pub struct LockFile {
    file: File,
    owner: u32,
}

impl LockFile {
    pub fn new(file: File) -> Self {
        Self { file, owner: std::process::id() }
    }
}

impl std::ops::Deref for LockFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.file
    }
}

impl Drop for LockFile {
    fn drop(&mut self) {
        if self.owner == std::process::id() {
            // 取っていない file でも呼んでよい。 外せなくても、 この後の close で外れる
            let _ = unlock(&self.file);
        }
    }
}

/// [`lock_exclusive`] で取った lock を明示的に解放する。 `LockOutcome::Unsupported`
/// だった file に対して呼んでも成功扱い (解放するものが無い)。
pub fn unlock(f: &File) -> io::Result<()> {
    match f.unlock() {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::Unsupported => fallback_unlock(f),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn fallback_lock_exclusive(f: &File) -> io::Result<LockOutcome> {
    match raw_flock(f, libc::LOCK_EX) {
        Ok(()) => Ok(LockOutcome::Locked),
        Err(e) if lock_unavailable(&e) => Ok(LockOutcome::Unsupported),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn fallback_try_lock(f: &File) -> io::Result<bool> {
    match raw_flock(f, libc::LOCK_EX | libc::LOCK_NB) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(e) if lock_unavailable(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn fallback_try_lock_outcome(f: &File) -> io::Result<Option<LockOutcome>> {
    match raw_flock(f, libc::LOCK_EX | libc::LOCK_NB) {
        Ok(()) => Ok(Some(LockOutcome::Locked)),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
        Err(e) if lock_unavailable(&e) => Ok(Some(LockOutcome::Unsupported)),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn fallback_exclusive_held(f: &File) -> io::Result<Option<bool>> {
    match raw_flock(f, libc::LOCK_SH | libc::LOCK_NB) {
        Ok(()) => {
            fallback_unlock(f)?;
            Ok(Some(false))
        }
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(Some(true)),
        Err(e) if lock_unavailable(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn fallback_unlock(f: &File) -> io::Result<()> {
    match raw_flock(f, libc::LOCK_UN) {
        Ok(()) => Ok(()),
        // lock が取れていない file なので、 解放できないのは想定内。
        Err(e) if lock_unavailable(&e) => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
fn raw_flock(f: &File, op: libc::c_int) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    loop {
        if unsafe { libc::flock(f.as_raw_fd(), op) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        // blocking LOCK_EX は signal で中断され得る。 std の cvt と同じく取り直す。
        if e.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(e);
    }
}

/// 「この FS は lock を持たない」 を表す errno か。 flock が無い FS では
/// カーネル/ドライバによって返る errno が割れる。
#[cfg(unix)]
fn lock_unavailable(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported
        || matches!(
            e.raw_os_error(),
            Some(libc::ENOSYS) | Some(libc::EOPNOTSUPP) | Some(libc::ENOLCK)
        )
}

/// unix 以外で std が `Unsupported` を返す経路は現状無い (Windows は LockFileEx)。
/// 万一返ってきても open 自体は通す。
#[cfg(not(unix))]
fn fallback_lock_exclusive(_f: &File) -> io::Result<LockOutcome> {
    Ok(LockOutcome::Unsupported)
}

#[cfg(not(unix))]
fn fallback_try_lock(_f: &File) -> io::Result<bool> {
    Ok(false)
}

#[cfg(not(unix))]
fn fallback_try_lock_outcome(_f: &File) -> io::Result<Option<LockOutcome>> {
    Ok(Some(LockOutcome::Unsupported))
}

#[cfg(not(unix))]
fn fallback_exclusive_held(_f: &File) -> io::Result<Option<bool>> {
    Ok(None)
}

#[cfg(not(unix))]
fn fallback_unlock(_f: &File) -> io::Result<()> {
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::io::AsRawFd;

    /// 非 blocking で取れるか試すだけの probe (別 fd = 別 open file description)。
    fn probe_locked(f: &File) -> bool {
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) != 0 }
    }

    fn open(path: &std::path::Path) -> File {
        std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(path)
            .unwrap()
    }

    /// Android (bionic) で実際に走る経路を host で固定する。 **排他が効くこと**
    /// (別 fd から取れない) と、 **close / unlock で解放されること** の両方。
    /// no-op 実装に差し替えると 1 つ目の assert が落ちる。
    ///
    /// fcntl record lock ではこの test は通らない (同一プロセスの別 fd から
    /// 常に取れてしまう) — flock を選んだ理由そのもの。
    #[test]
    fn fallback_lock_excludes_other_fd_and_releases() {
        // 並走 cargo test と衝突しないよう pid を混ぜる。
        let dir = std::env::temp_dir().join(format!("enchudb-filelock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lock");

        let held = open(&path);
        assert_eq!(fallback_lock_exclusive(&held).unwrap(), LockOutcome::Locked);

        let other = open(&path);
        assert!(
            probe_locked(&other),
            "別 fd から取れてしまう = 排他が効いていない"
        );

        // unlock で解放 → 別 fd から取れる。
        fallback_unlock(&held).unwrap();
        assert!(!probe_locked(&other), "unlock 後は取れるはず");

        // close でも解放される。
        drop(other);
        let after_close = open(&path);
        assert_eq!(
            fallback_lock_exclusive(&after_close).unwrap(),
            LockOutcome::Locked
        );

        drop(held);
        drop(after_close);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #323: try は保持中なら block せず false、 解放後は true。 fallback (Android の経路) も同じ。
    #[test]
    fn try_lock_does_not_block_and_reports_holder() {
        let dir = std::env::temp_dir().join(format!("enchudb-filelock-try-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lock");
        let held = open(&path);
        assert_eq!(lock_exclusive(&held).unwrap(), LockOutcome::Locked);
        let other = open(&path);
        assert!(!try_lock_exclusive(&other).unwrap(), "保持中なのに取れた");
        assert!(!fallback_try_lock(&other).unwrap(), "fallback: 保持中なのに取れた");
        drop(held);
        assert!(try_lock_exclusive(&other).unwrap(), "解放後に取れない");
        unlock(&other).unwrap();
        assert!(fallback_try_lock(&other).unwrap(), "fallback: 解放後に取れない");
        drop(other);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #395: 排他の保持者が居るかを、 共有 lock を持ち続けずに見る。 読み取りだけで開いた fd からも。 見た後は
    /// 書き手が排他を取れる (見る側が lock を残さない)。 fallback (Android の経路) も同じ。
    #[test]
    fn exclusive_held_probes_without_keeping_a_lock() {
        let dir = std::env::temp_dir().join(format!("enchudb-filelock-held-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lock");
        let writer = open(&path);
        let reader = std::fs::File::open(&path).unwrap();
        assert_eq!(exclusive_held(&reader).unwrap(), Some(false));
        assert_eq!(fallback_exclusive_held(&reader).unwrap(), Some(false));
        assert!(try_lock_exclusive(&writer).unwrap(), "見た側が共有 lock を残している");
        assert_eq!(exclusive_held(&reader).unwrap(), Some(true));
        assert_eq!(fallback_exclusive_held(&reader).unwrap(), Some(true));
        unlock(&writer).unwrap();
        assert_eq!(exclusive_held(&reader).unwrap(), Some(false));
        drop((writer, reader));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1141: fd の写し (子 process が exec までに持つ物と同じ) が残っていても、 落とせば外れる。 対照: 素の `File` は残る。
    #[test]
    fn lock_file_releases_while_a_copy_of_the_fd_is_open() {
        let dir = std::env::temp_dir().join(format!("enchudb-filelock-copy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lock");
        let other = open(&path);

        let plain = open(&path);
        assert_eq!(lock_exclusive(&plain).unwrap(), LockOutcome::Locked);
        let copy = plain.try_clone().unwrap();
        drop(plain);
        assert_eq!(exclusive_held(&other).unwrap(), Some(true), "対照: 写しが残る間は close では外れない");
        drop(copy);

        let held = LockFile::new(open(&path));
        assert_eq!(lock_exclusive(&held).unwrap(), LockOutcome::Locked);
        let copy = held.try_clone().unwrap();
        drop(held);
        assert_eq!(exclusive_held(&other).unwrap(), Some(false), "写しが残っていても外れる");
        drop((copy, other));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 公開 API 経路 (host では std が flock を持つので std 側を通る) も一応。
    #[test]
    fn public_lock_unlock_roundtrip() {
        let dir = std::env::temp_dir().join(format!("enchudb-filelock-pub-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lock");
        let f = open(&path);
        assert_eq!(lock_exclusive(&f).unwrap(), LockOutcome::Locked);
        unlock(&f).unwrap();
        let other = open(&path);
        assert!(!probe_locked(&other), "unlock 後は別 fd から取れるはず");
        drop(other);
        drop(f);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

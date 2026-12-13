//! 電源断の模擬 (crashsim) の控えが、 控えのある file を `releasing` を通さずに手放した後 (同じ process の他の試験が dir ごと消す等)、
//! その inode の番号を引き継いだ別の file に写らないこと。
//!
//! 前は控えの鍵が (device, inode) だけで、 書き出していない file (fsync しない segment の manifest) の像が、 番号を引き継いだ前の file の
//! 控えの中身になった (像を開く所が manifest を UTF-8 でないと読んで開けなかった: 列の履歴の電源断の試験を同じ process の他の試験と
//! 並べて回した時の落ち)。 鍵に作った時刻を足して直した。
//!
//! cargo test -p enchudb-oplog --features crashsim --test crashsim_inode_reuse

#![cfg(all(feature = "crashsim", unix))]

use enchudb_oplog::crashsim::{self, Mode};
use std::io::Write;
use std::os::unix::fs::MetadataExt;

#[test]
fn a_released_inode_does_not_carry_its_saved_pages_to_the_next_file() {
    let root = std::env::temp_dir().join(format!("enchu-crashsim-inode-{}", std::process::id()));
    let img = std::env::temp_dir().join(format!("enchu-crashsim-inode-{}-img", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&img);
    std::fs::create_dir_all(&root).unwrap();
    crashsim::start();
    // 控えのある file を作って、 `releasing` を通さずに消す (他の試験の後始末と同じ)。 次に作る file が同じ inode の番号を引き継ぐまで
    // 繰り返す (ext4 / overlayfs は空いた番号をすぐ渡す。 渡さない FS では確かめられないので飛ばす)
    let mut reused = false;
    for i in 0..64 {
        let a = root.join(format!("a{i}"));
        {
            let mut f = std::fs::File::create(&a).unwrap();
            f.write_all(&[0xFFu8; 4096]).unwrap();
            f.sync_all().unwrap();
        }
        crashsim::file_synced(&a);
        let ino = std::fs::metadata(&a).unwrap().ino();
        std::fs::remove_file(&a).unwrap();
        let b = root.join("manifest");
        let _ = std::fs::remove_file(&b);
        {
            let mut f = std::fs::File::create(&b).unwrap();
            f.write_all(b"text that is never synced\n").unwrap();
        }
        if std::fs::metadata(&b).unwrap().ino() == ino {
            reused = true;
            break;
        }
    }
    if reused {
        crashsim::capture(&root, &img, Mode::Lost).unwrap();
        let got = std::fs::read(img.join("manifest")).unwrap();
        assert!(got.iter().all(|&x| x == 0), "書き出していない file の像に、 番号を引き継いだ前の file の控えが写った: {:?}", &got[..got.len().min(16)]);
    } else {
        eprintln!("skip: この FS は inode の番号をすぐ引き継がない");
    }
    crashsim::stop();
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&img);
}

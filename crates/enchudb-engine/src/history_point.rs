//! ローカルの複数列の履歴を同じ時点で控える。書き手の時刻は列ごとに違ってよい。
//! 壁時計や確定時刻を進める操作ではなく、実際に足した entry までを記録する。

use super::{H_POINT_ID, HistCol, HistError, HistPin, MAX_POS, POINT_PAUSE};
use rand_core::{OsRng, RngCore};
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;

const COLUMN_BYTES: usize = 2 + 8 + 8 + 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Column {
    id: u16,
    declaration: u64,
    end: u64,
    time: u64,
}

/// [`Engine::history_point`](crate::Engine::history_point) が返す、選んだ列の履歴の位置。
///
/// 行のコピーは持たない。同じ DB の同じ宣言と、履歴の保持、読みたい行の元の eid が必要。
/// ファイルを複製して両方に書いた場合、複製元と複製先の区別はできない。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryPoint(Vec<Column>);

/// 履歴の位置を控える、読み直す、復号する時のエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HistoryPointError {
    /// 選んだ列が空、または同じ列が複数回ある。
    Columns,
    /// 書き込みと重なり、全列に共通の位置を確かめられなかった。再試行できる。
    Busy,
    /// 同期する DB、または読み取り専用の DB での作成。
    Unsupported,
    /// 列を選んでいない、DB や宣言が異なる、または控えたところまで履歴が届いていない。
    Mismatch,
    /// 形式、長さ、検査値が合わない。
    Invalid,
    /// まとめる控えが空、列の宣言が違う、または時刻・位置が戻っている。
    Sequence,
    /// 選んだ列の履歴に、入らなかった変更がある (空き不足など)。空きが戻った後にもう一度控えれば、
    /// 開き直さなくても足りない所を今の値に揃えて控える。次に書き手で開く時にも揃える。
    /// 履歴の識別番号を作れない時もこれを返す。
    Unavailable,
    /// 履歴を宣言していない、古い履歴を捨てた、または履歴を読めない。
    History(HistError),
}

impl std::fmt::Display for HistoryPointError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Columns => f.write_str("select one or more distinct history columns"),
            Self::Busy => f.write_str("concurrent writes prevented a stable history point, retry"),
            Self::Unsupported => {
                f.write_str("capture requires a writable local database without peer sync")
            }
            Self::Mismatch => {
                f.write_str("column or retained history does not match this history point")
            }
            Self::Invalid => f.write_str("invalid history point"),
            Self::Sequence => {
                f.write_str("expected one or more ordered points for the same history columns")
            }
            Self::Unavailable => {
                f.write_str("a change is missing from the history of a selected column, free disk space and retry")
            }
            Self::History(e) => write!(f, "history error: {e:?}"),
        }
    }
}

impl std::error::Error for HistoryPointError {}

impl From<HistError> for HistoryPointError {
    fn from(e: HistError) -> Self {
        Self::History(e)
    }
}

impl HistCol {
    // 列の宣言の lock の下で決める。新しい宣言は空の header を持ち、同じ ms に宣言し直しても区別する。
    fn point_id(&self) -> Result<u64, HistoryPointError> {
        let id = self.meta_u64(H_POINT_ID);
        if id != 0 {
            return Ok(id);
        }
        let mut bytes = [0; 8];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|_| HistoryPointError::Unavailable)?;
        let id = u64::from_le_bytes(bytes).max(1);
        self.put_meta_u64(H_POINT_ID, id);
        Ok(id)
    }
}

// decl_lock により控えを取る側は 1 人。書き手の加算と印を同じ atomic に置く。
// 加算が先なら必ず数え、印が先なら書き手は時刻を取る前に門の外で待つ。
struct Pause<'a>(&'a [HistPin<'a>]);

impl Drop for Pause<'_> {
    fn drop(&mut self) {
        for h in self.0 {
            for count in &h.inflight {
                count.fetch_and(!POINT_PAUSE, Ordering::Release);
            }
        }
    }
}

impl HistoryPoint {
    pub(crate) fn capture(cols: &[HistPin<'_>]) -> Result<Self, HistoryPointError> {
        let point = Self::positions(cols)?;
        // 書き手の居ない事を見た後に読む。書き手は出る前に印を立てるので、控えた位置までの抜けは必ず見える。
        if cols.iter().any(|h| h.gap_since() != 0) {
            return Err(HistoryPointError::Unavailable);
        }
        Ok(point)
    }

    fn positions(cols: &[HistPin<'_>]) -> Result<Self, HistoryPointError> {
        if cols.is_empty()
            || cols.len() > u16::MAX as usize
            || cols.windows(2).any(|w| w[0].hid >= w[1].hid)
        {
            return Err(HistoryPointError::Columns);
        }
        let mut point = Vec::with_capacity(cols.len());
        for h in cols {
            if h.readonly || h.is_sync() {
                return Err(HistoryPointError::Unsupported);
            }
            point.push(Column {
                id: h.hid,
                declaration: h.point_id()?,
                end: 0,
                time: 0,
            });
        }
        // len は同じ宣言では増えるだけ。1 周目に読んだ全列の長さが 2 周目にも同じなら、
        // 2 周の間の一時点に全てがその長さだった。時刻だけを先に取っている書き手も調べる。
        // 先に時刻を取った書き手はその時刻より後の entry を見る前から inflight にいる。
        // 書き終えていたら長さが変わる。WAL なしの時計も CAS で採番する。
        for (h, p) in cols.iter().zip(&mut point) {
            p.end = h.len.load(Ordering::SeqCst);
        }
        for (h, p) in cols.iter().zip(&mut point) {
            if h.linked_upto() < p.end {
                if h.inflight.iter().any(|c| c.load(Ordering::Acquire) != 0) {
                    return Self::contended(cols, point);
                }
                h.link_until(p.end, false);
            }
            if h.heads_stale() {
                return Err(HistError::Unavailable.into());
            }
            if h.linked_upto() != p.end {
                return Self::contended(cols, point);
            }
            p.time = h.top.load(Ordering::Acquire).max(h.horizon());
            if h.inflight.iter().any(|c| c.load(Ordering::Acquire) != 0)
                || h.len.load(Ordering::SeqCst) != p.end
            {
                return Self::contended(cols, point);
            }
        }
        Ok(Self(point))
    }

    // 更新が続いて 2 周の間に位置が変わった場合だけ。印のある間は lock も I/O も取らない。
    // 何列かにまたがる削除などが次の列で印を待つ場合も、こちらは試す回数を限って印を外す。
    fn contended(cols: &[HistPin<'_>], mut point: Vec<Column>) -> Result<Self, HistoryPointError> {
        let mut linked = vec![0; cols.len()];
        {
            // 印より先に握り、全ての印を外してから放す。普通の書き込みはこの lock に触らない。
            let _gates: Vec<_> = cols.iter().map(|h| h.point_gate.write()).collect();
            for h in cols {
                for count in &h.inflight {
                    count.fetch_or(POINT_PAUSE, Ordering::AcqRel);
                }
            }
            let _pause = Pause(cols);
            let start = std::time::Instant::now();
            let mut attempts = 0;
            while cols.iter().any(|h| {
                h.inflight
                    .iter()
                    .any(|c| c.load(Ordering::Acquire) != POINT_PAUSE)
            }) {
                attempts += 1;
                if attempts == 1024 || start.elapsed() >= std::time::Duration::from_millis(2) {
                    return Err(HistoryPointError::Busy);
                }
                if attempts < 16 {
                    std::hint::spin_loop();
                } else if attempts < 128 {
                    std::thread::yield_now();
                } else {
                    std::thread::sleep(std::time::Duration::from_micros(25));
                }
            }
            for ((h, p), cursor) in cols.iter().zip(&mut point).zip(&mut linked) {
                p.end = h.len();
                *cursor = h.linked_upto();
                p.time = h.top.load(Ordering::Acquire).max(h.horizon());
            }
        }
        // 係は linked_upto より先に top を進める。控えた位置までに残った分の時刻だけ
        // を、印を外してから合わせる。その後に書いた entry は見ない。
        for ((h, p), from) in cols.iter().zip(&mut point).zip(linked) {
            if from < p.end {
                h.link_until(p.end, false);
                if h.linked_upto() < p.end {
                    return Err(HistoryPointError::Busy);
                }
                let _apply = h.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                if h.linked_upto() == p.end {
                    p.time = p.time.max(h.top.load(Ordering::Acquire));
                } else {
                    for idx in from..p.end {
                        // 繋ぎ終えた所の読めない位置は、足せなかった穴。cell も変わっていれば列の印で断る
                        if let Some(e) = h.valid(idx) {
                            p.time = p.time.max(e.time);
                        }
                    }
                }
            }
            if h.heads_stale() {
                return Err(HistError::Unavailable.into());
            }
        }
        Ok(Self(point))
    }

    // 読み手が pin している列そのもので照合する。時刻だけを取り出して別の宣言に使わない。
    pub(crate) fn time(&self, h: &HistCol) -> Result<u64, HistoryPointError> {
        let i = self
            .0
            .binary_search_by_key(&h.hid, |c| c.id)
            .map_err(|_| HistoryPointError::Mismatch)?;
        let c = self.0[i];
        if h.is_sync()
            || c.declaration != h.meta_u64(H_POINT_ID)
            || c.end > h.linked_upto()
            || c.time > h.clock()
        {
            return Err(HistoryPointError::Mismatch);
        }
        let starts_at = h.horizon();
        if c.time < starts_at {
            return Err(HistError::TooOld { starts_at }.into());
        }
        Ok(c.time)
    }

    fn header(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(22 + COLUMN_BYTES * self.0.len());
        out.extend_from_slice(b"EHP1");
        out.extend_from_slice(&(self.0.len() as u16).to_le_bytes());
        for c in &self.0 {
            out.extend_from_slice(&c.id.to_le_bytes());
            out.extend_from_slice(&c.declaration.to_le_bytes());
            out.extend_from_slice(&c.end.to_le_bytes());
            out.extend_from_slice(&c.time.to_le_bytes());
        }
        out
    }

    /// この控えを保存する。DB の書き出しとは独立。検査値は破損検出用。
    pub fn to_bytes(&self) -> Vec<u8> {
        seal(self.header())
    }

    /// 同じ列の控えを 1 件以上、取った順にまとめる。最初の控えの後は列ごとに、
    /// 変化なし・同じ進み幅の繰り返しは 1 B 以下、それ以外は位置と時刻の差分だけ。
    /// 1 件なら [`Self::to_bytes`] と同じ。
    /// 控えをまとめても、DB 側の履歴や値は別に必要。
    pub fn encode_series(points: &[Self]) -> Result<Vec<u8>, HistoryPointError> {
        let first = points.first().ok_or(HistoryPointError::Sequence)?;
        let mut out = first.header();
        let mut steps = vec![(0, 0); first.0.len()];
        let mut controls = Controls::default();
        for pair in points.windows(2) {
            if pair[1].0.len() != steps.len() {
                return Err(HistoryPointError::Sequence);
            }
            for ((a, b), step) in pair[0].0.iter().zip(&pair[1].0).zip(&mut steps) {
                if a.id != b.id
                    || a.declaration != b.declaration
                    || a.end > b.end
                    || a.time > b.time
                {
                    return Err(HistoryPointError::Sequence);
                }
                let delta = (b.end - a.end, b.time - a.time);
                if delta == (0, 0) || delta == *step {
                    controls.push(delta != (0, 0), &mut out);
                } else {
                    controls.flush(&mut out);
                    // 位置は MAX_POS (2^56) 以下。0 と 1 を印に空ける。
                    put_varint(&mut out, delta.0 + 2);
                    put_varint(&mut out, delta.1);
                    *step = delta;
                }
            }
        }
        controls.flush(&mut out);
        Ok(seal(out))
    }

    /// [`Self::to_bytes`] で保存した 1 件を読み戻す。DB との照合は読み取る列ごとに行う。
    pub fn from_bytes(data: &[u8]) -> Result<Self, HistoryPointError> {
        let (point, rest) = Self::read_header(data)?;
        if !rest.is_empty() {
            return Err(HistoryPointError::Invalid);
        }
        Ok(point)
    }

    /// [`Self::encode_series`] でまとめた控えを順に読み戻す。
    pub fn decode_series(data: &[u8]) -> Result<Vec<Self>, HistoryPointError> {
        use HistoryPointError::Invalid;
        let (first, mut rest) = Self::read_header(data)?;
        let mut steps = vec![(0, 0); first.0.len()];
        let mut points = vec![first];
        let mut controls = Controls::default();
        // 2 B で最長 6 列。入力中の個数を信じて確保しない。
        while controls.len > 0 || !rest.is_empty() {
            let needed = steps.len().saturating_sub(usize::from(controls.len));
            if rest.len() < needed.div_ceil(3) {
                return Err(Invalid);
            }
            let mut next = points.last().unwrap().clone();
            for (c, step) in next.0.iter_mut().zip(&mut steps) {
                match controls.tag(&mut rest)? {
                    0 => continue,
                    1 if *step == (0, 0) => return Err(Invalid),
                    1 => {}
                    n => {
                        let delta = (n - 2, take_varint(&mut rest)?);
                        if delta == (0, 0) || delta == *step {
                            return Err(Invalid);
                        }
                        *step = delta;
                    }
                }
                c.end = c
                    .end
                    .checked_add(step.0)
                    .filter(|&n| n <= MAX_POS)
                    .ok_or(Invalid)?;
                c.time = c.time.checked_add(step.1).ok_or(Invalid)?;
            }
            points.push(next);
        }
        Ok(points)
    }

    fn read_header(data: &[u8]) -> Result<(Self, &[u8]), HistoryPointError> {
        if data.len() < 22 || &data[..4] != b"EHP1" {
            return Err(HistoryPointError::Invalid);
        }
        let n = u16::from_le_bytes(data[4..6].try_into().unwrap()) as usize;
        let (payload, check) = data.split_at(data.len() - 16);
        let end = 6 + COLUMN_BYTES * n;
        if n == 0 || payload.len() < end || &Sha256::digest(payload)[..16] != check {
            return Err(HistoryPointError::Invalid);
        }
        let mut columns: Vec<Column> = Vec::with_capacity(n);
        for raw in payload[6..end].as_chunks::<COLUMN_BYTES>().0 {
            let c = Column {
                id: u16::from_le_bytes(raw[..2].try_into().unwrap()),
                declaration: u64::from_le_bytes(raw[2..10].try_into().unwrap()),
                end: u64::from_le_bytes(raw[10..18].try_into().unwrap()),
                time: u64::from_le_bytes(raw[18..].try_into().unwrap()),
            };
            if c.declaration == 0
                || c.end > MAX_POS
                || columns.last().is_some_and(|old| old.id >= c.id)
            {
                return Err(HistoryPointError::Invalid);
            }
            columns.push(c);
        }
        Ok((Self(columns), &payload[end..]))
    }
}

// 列の順に 0 (変化なし) と 1 (直前の非ゼロの進み幅) を並べる。列や控えの境をまたげる。
// 3〜6 個は上から順に 1 bit ずつ、先頭に長さが分かる 1 を置く。
// 例: 011 → [10001011, 00000000]。複数 B の最短 varint は 00 で終わらないので
// 位置の差分と区別できる。時刻の差分を読む時はこの印を見ない。
#[derive(Default)]
struct Controls {
    bits: u8,
    len: u8,
}

impl Controls {
    fn push(&mut self, repeat: bool, out: &mut Vec<u8>) {
        self.bits = (self.bits << 1) | u8::from(repeat);
        self.len += 1;
        if self.len == 6 {
            self.flush(out);
        }
    }

    fn flush(&mut self, out: &mut Vec<u8>) {
        match self.len {
            0 => return,
            1 => out.push(self.bits),
            2 => out.extend_from_slice(&[self.bits >> 1, self.bits & 1]),
            n => out.extend_from_slice(&[0x80 | (1 << n) | self.bits, 0]),
        }
        *self = Self::default();
    }

    fn tag(&mut self, input: &mut &[u8]) -> Result<u64, HistoryPointError> {
        if self.len == 0 {
            let [b @ 0x88..=0xff, 0, tail @ ..] = *input else {
                return take_varint(input);
            };
            self.bits = b & 0x7f;
            self.len = self.bits.ilog2() as u8;
            *input = tail;
        }
        self.len -= 1;
        Ok(u64::from((self.bits >> self.len) & 1))
    }
}

fn seal(mut payload: Vec<u8>) -> Vec<u8> {
    payload.extend_from_slice(&Sha256::digest(&payload)[..16]);
    payload
}

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push((n as u8) | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn take_varint(input: &mut &[u8]) -> Result<u64, HistoryPointError> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = input.split_first().ok_or(HistoryPointError::Invalid)?;
        *input = rest;
        if (shift != 0 && b == 0) || (shift == 63 && b > 1) {
            return Err(HistoryPointError::Invalid);
        }
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    Err(HistoryPointError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use HistoryPointError::{Invalid, Sequence};

    fn point(end: u64, time: u64) -> HistoryPoint {
        HistoryPoint(vec![Column {
            id: 7,
            declaration: 12,
            end,
            time,
        }])
    }

    #[test]
    fn repeated_steps_skip_idle_points_and_handle_large_deltas() {
        let points = [
            point(0, 0),
            point(2, 9),
            point(2, 9),
            point(4, 18),
            point(6, 27),
            point(MAX_POS, u64::MAX),
        ];
        let encoded = HistoryPoint::encode_series(&points).unwrap();
        assert_eq!(&encoded[32..36], &[4, 9, 0x8b, 0]);
        assert_eq!(HistoryPoint::decode_series(&encoded).unwrap(), points);
        assert_eq!(HistoryPoint::from_bytes(&encoded), Err(Invalid));
        assert_eq!(
            HistoryPoint::encode_series(&points[..1]).unwrap(),
            points[0].to_bytes()
        );
        assert_eq!(HistoryPoint::encode_series(&[]), Err(Sequence));
        assert_eq!(
            HistoryPoint::encode_series(&[point(4, 2), point(1, 4)]),
            Err(Sequence)
        );
        assert_eq!(
            HistoryPoint::encode_series(&[point(1, 4), point(4, 2)]),
            Err(Sequence)
        );
        for i in 0..encoded.len() {
            assert_eq!(HistoryPoint::decode_series(&encoded[..i]), Err(Invalid));
            let mut bad = encoded.clone();
            bad[i] ^= 1;
            assert_eq!(HistoryPoint::decode_series(&bad), Err(Invalid));
        }
    }

    #[test]
    fn every_control_pattern_round_trips_across_points() {
        for n in 1..=12 {
            for bits in 0..(1u32 << n) {
                let mut end = 134;
                // 134 + 2 = 136 は 88 01。まとめた印の 88 00 と区別する。
                let mut points = vec![point(0, 0), point(end, 1)];
                for i in 0..n {
                    end += 134 * u64::from((bits >> i) & 1);
                    points.push(point(end, end / 134));
                }
                let data = HistoryPoint::encode_series(&points).unwrap();
                let expected = (n / 6) * 2 + (n % 6).min(2);
                assert_eq!(data.len(), 48 + 3 + expected);
                assert_eq!(HistoryPoint::decode_series(&data).unwrap(), points);
            }
        }
    }

    #[test]
    fn controls_cross_columns_and_reject_unfinished_groups() {
        let mut first = point(0, 0);
        let mut other = first.0[0];
        other.id += 1;
        first.0.push(other);
        let mut next = first.clone();
        next.0[0].time = 136;
        let repeated = vec![next.clone(); 8];
        let points: Vec<_> = std::iter::once(first.clone()).chain(repeated).collect();
        let data = HistoryPoint::encode_series(&points).unwrap();
        assert_eq!(HistoryPoint::decode_series(&data).unwrap(), points);
        for tail in [
            &[0x88][..],
            &[0x88, 0],
            &[0x8f, 0],
            &[3, 0x88, 0],
            &[0x87, 0],
        ] {
            let mut payload = first.header();
            payload.extend_from_slice(tail);
            assert_eq!(HistoryPoint::decode_series(&seal(payload)), Err(Invalid));
        }
    }

    #[test]
    fn mixed_series_preserve_every_column_and_accept_literal_tags() {
        for width in [1, 2, 3, 4, 5, 6, 7, 13, 32, 257] {
            let cols = (0..width)
                .map(|id| Column {
                    id,
                    declaration: u64::from(id) + 1,
                    end: 0,
                    time: 0,
                })
                .collect();
            let mut p = HistoryPoint(cols);
            let mut literal = p.header();
            let mut points = vec![p.clone()];
            let mut strides = vec![(0, 0); p.0.len()];
            for row in 0..71 {
                for (col, stride) in p.0.iter_mut().zip(&mut strides) {
                    let delta = match (col.id * 11 + row * 5) % 13 {
                        0 => (0, 136),
                        1 => (134, 1),
                        2 => (1 << 20, 0),
                        3..=6 => (0, 0),
                        _ => *stride,
                    };
                    col.end += delta.0;
                    col.time += delta.1;
                    if delta == (0, 0) {
                        literal.push(0);
                    } else if *stride == delta {
                        literal.push(1);
                    } else {
                        put_varint(&mut literal, delta.0 + 2);
                        put_varint(&mut literal, delta.1);
                        *stride = delta;
                    }
                }
                points.push(p.clone());
            }
            let bytes = HistoryPoint::encode_series(&points).unwrap();
            let literal = seal(literal);
            assert!(bytes.len() <= literal.len());
            assert_eq!(HistoryPoint::decode_series(&literal).unwrap(), points);
            assert_eq!(HistoryPoint::decode_series(&bytes).unwrap(), points);
        }
    }

    #[test]
    fn reject_malformed_points_even_with_a_valid_checksum() {
        let reject = |header: &HistoryPoint, tail: &[u8]| {
            let mut b = header.header();
            b.extend_from_slice(tail);
            assert_eq!(
                HistoryPoint::decode_series(&seal(b)),
                Err(Invalid),
                "{tail:?}"
            );
        };
        let a = point(1, 2);
        reject(&a, &[1]);
        reject(&a, &[128, 0]);
        reject(&a, &[0x87, 0]);
        reject(&a, &[0x8f, 0]);
        reject(&a, &[3, 0x88, 0]);
        reject(&a, &[2, 0]);
        reject(&a, &[3, 1, 3, 1]);
        reject(&a, &[3, 128]);
        reject(&a, &[3, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2]);
        reject(&point(MAX_POS, 0), &[3, 0]);
        reject(&point(0, u64::MAX), &[2, 1]);
        reject(&point(MAX_POS + 1, 0), &[]);
        let mut other = a.clone();
        other.0[0].declaration = 0;
        reject(&other, &[]);
        let mut b = HistoryPoint(vec![a.0[0], a.0[0]]);
        reject(&b, &[]);
        b.0[1].id += 1;
        reject(&b, &[0]);
        assert_eq!(HistoryPoint::encode_series(&[a.clone(), b]), Err(Sequence));
        other.0[0].declaration = 57;
        assert_eq!(HistoryPoint::encode_series(&[a, other]), Err(Sequence));
    }
}

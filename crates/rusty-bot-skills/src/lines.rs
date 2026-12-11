use crate::{SkillError as E, SkillLines, SkillResult, SkillStream, MAX_CONTROL_BYTES};
use futures::StreamExt;

pub const MAX_READ_LINES: usize = 500;
pub const MAX_TEXT_SCAN_BYTES: u64 = 32 * 1024 * 1024;

/// Read complete UTF-8 lines, including their exact delimiters. Skip earlier
/// lines without accumulating them and stop at the first byte showing another
/// page exists once the requested number of lines has been returned.
pub async fn read_text_page(
    path: &str,
    mut chunks: SkillStream,
    offset: usize,
    limit: usize,
) -> SkillResult<SkillLines> {
    if offset == 0 || !(1..=MAX_READ_LINES).contains(&limit) {
        return Err(E::Invalid);
    }
    let mut skipped = offset - 1;
    let mut count = 0;
    let mut text = Vec::new();
    let mut line = Vec::new();
    // Account for JSON escapes and the fixed response fields as well as the
    // file bytes. Keep enough room for both offsets even at usize::MAX.
    let mut left = MAX_CONTROL_BYTES
        .checked_sub(128 + escaped_len(path.as_bytes()))
        .ok_or(E::Limit)?;
    let mut scanned = 0;
    while let Some(bytes) = chunks.next().await {
        let bytes = bytes?;
        scanned += bytes.len() as u64;
        if scanned > MAX_TEXT_SCAN_BYTES {
            return Err(E::Limit);
        }
        for piece in bytes.split_inclusive(|n| *n == b'\n') {
            if skipped != 0 {
                if piece.ends_with(b"\n") {
                    skipped -= 1;
                }
                continue;
            }
            let cost = escaped_len(piece);
            if count == limit || cost > left {
                if count == 0 {
                    return Err(E::Limit);
                }
                return page(path, offset, count, text, true);
            }
            left -= cost;
            line.extend_from_slice(piece);
            if piece.ends_with(b"\n") {
                text.append(&mut line);
                count += 1;
            }
        }
    }
    text.append(&mut line);
    page(path, offset, count, text, false)
}

fn escaped_len(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            0..=31 => 6,
            _ => 1,
        })
        .sum()
}

fn page(
    path: &str,
    offset: usize,
    count: usize,
    text: Vec<u8>,
    more: bool,
) -> SkillResult<SkillLines> {
    let text = String::from_utf8(text).map_err(|_| E::Binary)?;
    if text
        .chars()
        .any(|ch| ch.is_control() && !matches!(ch, '\r' | '\n' | '\t'))
    {
        return Err(E::Binary);
    }
    Ok(SkillLines {
        path: path.into(),
        text,
        offset,
        next_offset: if more {
            Some(offset.checked_add(count).ok_or(E::Limit)?)
        } else {
            None
        },
    })
}

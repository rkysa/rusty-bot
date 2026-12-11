use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rusty_bot_objects::{ObjectError, ObjectResult, MAX_KEY_BYTES};
use rusty_bot_workspace::SearchPage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;

const MAX_CURSOR_BYTES: usize = 4096;
const MAX_ROWS: usize = 50_000;
const MAX_OUTPUT_BYTES: usize = 50 * 1024;

#[derive(Clone, Serialize, Deserialize)]
struct Position {
    key: String,
    row: u64,
    offset: usize,
}

#[derive(Clone, Copy)]
pub(super) enum RowOrder {
    Lexical,
    Tree,
}

pub(super) struct Pager {
    order: RowOrder,
    scope: [u8; 32],
    start: Option<Position>,
    next: Option<Position>,
    limit: usize,
    cap: usize,
    used: usize,
    lines: Vec<String>,
    matched: u64,
    truncated_bytes: bool,
    truncated_lines: bool,
}

// An object may be classified as binary after some of its bytes have been
// scanned. Roll back only that object's tentative rows, without copying a page.
pub(super) struct Checkpoint {
    len: usize,
    used: usize,
    matched: u64,
    truncated_lines: bool,
}

impl Pager {
    pub fn checkpoint(&self) -> Checkpoint {
        debug_assert!(self.next.is_none());
        Checkpoint {
            len: self.lines.len(),
            used: self.used,
            matched: self.matched,
            truncated_lines: self.truncated_lines,
        }
    }

    pub fn rollback(&mut self, checkpoint: Checkpoint) {
        self.lines.truncate(checkpoint.len);
        self.used = checkpoint.used;
        self.matched = checkpoint.matched;
        self.truncated_lines = checkpoint.truncated_lines;
        self.truncated_bytes = false;
        self.next = None;
    }

    pub fn new(
        query: &Value,
        cursor: Option<String>,
        limit: usize,
        cap: usize,
        order: RowOrder,
    ) -> ObjectResult<Self> {
        if limit == 0 || cap == 0 {
            return Err(ObjectError::Invalid("search limits"));
        }
        let scope =
            Sha256::digest(serde_json::to_vec(query).map_err(|_| ObjectError::Unavailable)?).into();
        let invalid = ObjectError::Invalid("search cursor");
        let start = match cursor {
            None => None,
            Some(cursor) if cursor.len() <= MAX_CURSOR_BYTES => {
                let data = URL_SAFE_NO_PAD
                    .decode(cursor)
                    .map_err(|_| invalid.clone())?;
                let (expected, body) = data.split_at_checked(32).ok_or_else(|| invalid.clone())?;
                let position: Position =
                    serde_json::from_slice(body).map_err(|_| invalid.clone())?;
                if expected != scope
                    || position.key.is_empty()
                    || position.key.len() > MAX_KEY_BYTES + 1
                    || position.key.chars().any(char::is_control)
                    || position.offset >= MAX_OUTPUT_BYTES
                {
                    return Err(invalid);
                }
                Some(position)
            }
            Some(_) => return Err(invalid),
        };
        Ok(Self {
            order,
            scope,
            start,
            next: None,
            limit: limit.min(MAX_ROWS),
            cap: cap.min(MAX_OUTPUT_BYTES),
            used: 0,
            lines: Vec::new(),
            matched: 0,
            truncated_bytes: false,
            truncated_lines: false,
        })
    }

    pub fn compare_keys(&self, left: &str, right: &str) -> Ordering {
        match self.order {
            RowOrder::Lexical => left.cmp(right),
            // rg --sort path walks sibling names in order before descending.
            // For example, a/one.txt precedes a.txt, not the other way around.
            RowOrder::Tree => left.split('/').cmp(right.split('/')),
        }
    }

    pub fn starts_after(&self, key: &str) -> bool {
        self.start
            .as_ref()
            .is_some_and(|pos| self.compare_keys(key, &pos.key).is_lt())
    }

    pub fn pause_before(&mut self, key: &str) {
        self.next = Some(Position {
            key: key.into(),
            row: 0,
            offset: 0,
        });
    }

    pub fn has_more(&self) -> bool {
        self.next.is_some()
    }

    /// Add one ordered row. Stop after the first omitted row, including any
    /// UTF-8-safe partial row when it can't fit into an empty page.
    pub fn push(
        &mut self,
        key: &str,
        row: u64,
        text: &str,
        matched: bool,
        clipped: bool,
    ) -> ObjectResult<()> {
        if self.has_more() {
            return Ok(());
        }
        let offset = if let Some(start) = &self.start {
            match self
                .compare_keys(key, &start.key)
                .then_with(|| row.cmp(&start.row))
            {
                Ordering::Less => return Ok(()),
                Ordering::Equal => start.offset,
                Ordering::Greater => 0,
            }
        } else {
            0
        };
        let text = text
            .get(offset..)
            .ok_or(ObjectError::Invalid("search cursor"))?;
        let newline = usize::from(!self.lines.is_empty());
        let available = self.cap.saturating_sub(self.used + newline);
        if self.lines.len() >= self.limit || text.len() > available {
            self.truncated_bytes = self.lines.len() < self.limit;
            let partial = if self.lines.is_empty() {
                let end = text.floor_char_boundary(available);
                if end == 0 {
                    return Err(ObjectError::Limit);
                }
                self.lines.push(text[..end].into());
                self.matched += u64::from(matched);
                self.truncated_lines |= clipped;
                end
            } else {
                0
            };
            self.next = Some(Position {
                key: key.into(),
                row,
                offset: offset + partial,
            });
        } else {
            self.used += text.len() + newline;
            self.lines.push(text.into());
            self.matched += u64::from(matched);
            self.truncated_lines |= clipped;
        }
        Ok(())
    }

    pub fn finish(self) -> ObjectResult<SearchPage> {
        let next_cursor = match self.next {
            Some(position) => {
                let mut data = self.scope.to_vec();
                serde_json::to_writer(&mut data, &position)
                    .map_err(|_| ObjectError::Unavailable)?;
                let cursor = URL_SAFE_NO_PAD.encode(data);
                if cursor.len() > MAX_CURSOR_BYTES {
                    return Err(ObjectError::Limit);
                }
                Some(cursor)
            }
            None => None,
        };
        Ok(SearchPage {
            has_more: next_cursor.is_some(),
            next_cursor,
            lines: self.lines,
            matched: self.matched,
            truncated_bytes: self.truncated_bytes,
            truncated_lines: self.truncated_lines,
            output_totals: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cursors_resume_partial_utf8_rows_and_bind_query_limits() {
        let query = json!(["ls", "scope", "root", 1, 4]);
        let mut page = Pager::new(&query, None, 1, 4, RowOrder::Lexical).unwrap();
        page.push("elm", 0, "é🌲", true, false).unwrap();
        let first = page.finish().unwrap();
        assert_eq!(first.lines, ["é"]);
        assert!(first.truncated_bytes);
        assert!(Pager::new(
            &json!(["ls", "other"]),
            first.next_cursor.clone(),
            1,
            4,
            RowOrder::Lexical
        )
        .is_err());
        let mut page = Pager::new(&query, first.next_cursor, 1, 4, RowOrder::Lexical).unwrap();
        page.push("elm", 0, "é🌲", true, false).unwrap();
        assert_eq!(page.finish().unwrap().lines, ["🌲"]);
    }
}

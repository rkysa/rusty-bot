use crate::{IoBudget, ObjectError, ObjectResult, ObjectStream};
use bytes::Bytes;
use futures::StreamExt;
use serde::Serialize;

pub const MAX_LINE_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TextLine {
    pub number: u64,
    pub text: String,
}

/// UTF-8/LF (or CRLF) lines over any bounded byte source. Does not buffer the
/// object. Overlong, non-UTF-8, and NUL-containing lines fail, not truncate.
/// A terminal failure remains an error on subsequent reads, not EOF.
pub struct TextLines {
    chunks: ObjectStream,
    pending: Bytes,
    line: Vec<u8>,
    number: u64,
    bytes_fetched: u64,
    ended: bool,
    failed: Option<ObjectError>,
    budget: IoBudget,
}
impl TextLines {
    pub fn new(chunks: ObjectStream, budget: IoBudget) -> Self {
        Self {
            chunks,
            pending: Bytes::new(),
            line: Vec::new(),
            number: 0,
            bytes_fetched: 0,
            ended: false,
            failed: None,
            budget,
        }
    }

    pub fn bytes_fetched(&self) -> u64 {
        self.bytes_fetched
    }

    pub async fn next_line(&mut self) -> ObjectResult<Option<TextLine>> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if self.ended {
            return Ok(None);
        }
        let result = self.read_line().await;
        match &result {
            Ok(None) => self.ended = true,
            Err(error) => self.failed = Some(error.clone()),
            Ok(Some(_)) => {}
        }
        result
    }

    async fn read_line(&mut self) -> ObjectResult<Option<TextLine>> {
        loop {
            self.budget.check()?;
            if self.pending.is_empty() {
                match self
                    .budget
                    .read(async { self.chunks.next().await.transpose() })
                    .await?
                {
                    Some(data) if !data.is_empty() && data.len() <= crate::MAX_CHUNK_BYTES => {
                        self.bytes_fetched = self.bytes_fetched.saturating_add(data.len() as u64);
                        self.pending = data;
                    }
                    Some(_) => return Err(ObjectError::Unavailable),
                    None if self.line.is_empty() => return Ok(None),
                    None => {
                        self.ended = true;
                        return self.finish(false).map(Some);
                    }
                }
            }
            let newline = self.pending.iter().position(|&b| b == b'\n');
            let end = newline.unwrap_or(self.pending.len());
            if self.line.len() + end > MAX_LINE_BYTES {
                return Err(ObjectError::Limit);
            }
            self.line.extend_from_slice(&self.pending.split_to(end));
            if newline.is_some() {
                let _ = self.pending.split_to(1);
                return self.finish(true).map(Some);
            }
        }
    }

    fn finish(&mut self, newline: bool) -> ObjectResult<TextLine> {
        const NON_TEXT: ObjectError = ObjectError::Invalid("object is not plain UTF-8 text");
        let mut text = String::from_utf8(std::mem::take(&mut self.line)).map_err(|_| NON_TEXT)?;
        if text.contains('\0') {
            return Err(NON_TEXT);
        }
        if newline && text.ends_with('\r') {
            text.pop();
        }
        self.number += 1;
        Ok(TextLine {
            number: self.number,
            text,
        })
    }
}

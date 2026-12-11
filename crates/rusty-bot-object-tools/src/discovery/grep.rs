use super::{
    clean_pattern, directory_prefix, name, Catalog, IgnoreKind, ObjectFiles, Pager, RowOrder,
    Traversal, MAX_PATTERN_BYTES, PATTERN_MEMORY,
};
use bytes::Bytes;
use futures::StreamExt;
use ignore::overrides::{Override, OverrideBuilder};
use regex::bytes::{Regex, RegexBuilder};
use rusty_bot_objects::{ObjectError, ObjectResult, ObjectStream, MAX_OBJECT_BYTES};
use rusty_bot_workspace::{GrepQuery, SearchPage};
use serde_json::json;
use std::collections::VecDeque;

const MAX_SCAN_BYTES: u64 = 256 * 1024 * 1024;
const MAX_SCAN_OBJECTS: usize = 4096;
const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONTEXT: usize = 1000;

pub(super) async fn search(
    files: &ObjectFiles,
    root: &str,
    query: GrepQuery,
    catalog: Option<&Catalog>,
) -> ObjectResult<SearchPage> {
    let mut page = Pager::new(
        &json!([
            "object_file_v1",
            files.scope,
            "grep",
            root,
            query.pattern,
            query.glob,
            query.literal,
            query.ignore_case,
            query.context,
            query.limit,
            query.byte_cap
        ]),
        query.cursor,
        query.limit,
        query.byte_cap,
        RowOrder::Tree,
    )?;
    if query.pattern.len() > MAX_PATTERN_BYTES || query.pattern.contains('\0') {
        return Err(ObjectError::Invalid("grep pattern"));
    }
    if query.context > MAX_CONTEXT {
        return Err(ObjectError::Limit);
    }
    let pattern = if query.literal {
        regex::escape(&query.pattern)
    } else {
        query.pattern
    };
    let matcher = RegexBuilder::new(&pattern)
        .case_insensitive(query.ignore_case)
        .size_limit(PATTERN_MEMORY)
        .dfa_size_limit(PATTERN_MEMORY)
        .build()
        .map_err(|_| ObjectError::Invalid("grep pattern"))?;
    let glob = overrides(query.glob.as_deref())?;
    let mut scan = Scan {
        files,
        matcher,
        context: query.context,
        left_bytes: MAX_SCAN_BYTES,
        left_objects: MAX_SCAN_OBJECTS,
    };
    let Some(catalog) = catalog else {
        // rg lets an explicit file bypass traversal ignores and path globs.
        scan.file(root, name(root), &mut page).await?;
        return page.finish();
    };
    let mut traversal = Traversal::new(files, root, catalog, IgnoreKind::Grep).await?;
    let prefix = directory_prefix(root);
    let mut entries: Vec<_> = catalog.entries().collect();
    entries.sort_unstable_by(|(left, _), (right, _)| page.compare_keys(left, right));
    for (key, node) in entries {
        let visible = traversal.visit(key, node, glob.as_ref()).await?;
        if node.is_dir() || !visible || page.starts_after(key) {
            continue;
        }
        let display = key.strip_prefix(&prefix).ok_or(ObjectError::Unavailable)?;
        scan.file(key, display, &mut page).await?;
        if page.has_more() {
            break;
        }
    }
    page.finish()
}

fn overrides(glob: Option<&str>) -> ObjectResult<Option<Override>> {
    let Some(glob) = glob else {
        return Ok(None);
    };
    let (sign, raw) = match glob.strip_prefix('!') {
        Some(rest) => ("!", rest),
        None => ("", glob),
    };
    let pattern = clean_pattern(raw)?;
    let mut builder = OverrideBuilder::new(".");
    let invalid = ObjectError::Invalid("grep glob");
    builder
        .add(&format!("{sign}{pattern}"))
        .map_err(|_| invalid.clone())?;
    Ok(Some(builder.build().map_err(|_| invalid)?))
}

struct Scan<'a> {
    files: &'a ObjectFiles,
    matcher: Regex,
    context: usize,
    left_bytes: u64,
    left_objects: usize,
}

impl Scan<'_> {
    async fn file(&mut self, key: &str, display: &str, page: &mut Pager) -> ObjectResult<()> {
        if page.starts_after(key) {
            return Ok(());
        }
        if self.left_objects == 0 {
            page.pause_before(key);
            return Ok(());
        }
        self.left_objects -= 1;
        // Reserve from the actual opened revision, not stale listing metadata.
        let read = match self
            .files
            .objects
            .open(
                key,
                self.left_bytes.min(MAX_OBJECT_BYTES),
                &self.files.budget,
            )
            .await
        {
            Ok(read) => read,
            Err(ObjectError::Limit) if self.left_bytes < MAX_OBJECT_BYTES => {
                page.pause_before(key);
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        self.left_bytes -= read.metadata.size;
        let checkpoint = page.checkpoint();
        let mut chunks = Lines::new(read.chunks);
        let mut previous = VecDeque::new();
        let mut after = 0;
        let mut number = 0;
        loop {
            self.files.budget.check()?;
            if page.has_more() {
                // An early match is still tentative. Drain the remainder of
                // this bounded object to detect late binary data or I/O errors
                // before publishing any of its rows or a continuation.
                if chunks.has_binary_tail().await? {
                    page.rollback(checkpoint);
                }
                break;
            }
            let line = match chunks.next().await? {
                Next::Line(line, newline) => (line, newline),
                Next::Eof => break,
                Next::Binary => {
                    page.rollback(checkpoint);
                    break;
                }
            };
            number += 1;
            if self.matcher.is_match(line.0) {
                for (n, prior) in previous.drain(..) {
                    emit(page, key, display, n, prior, false)?;
                    if page.has_more() {
                        break;
                    }
                }
                if !page.has_more() {
                    emit(page, key, display, number, render(line.0, line.1), true)?;
                }
                after = self.context;
            } else if after > 0 {
                emit(page, key, display, number, render(line.0, line.1), false)?;
                after -= 1;
            } else if self.context > 0 {
                if previous.len() == self.context {
                    previous.pop_front();
                }
                // Keep only formatted context candidates, not full long lines.
                previous.push_back((number, render(line.0, line.1)));
            }
        }
        Ok(())
    }
}

type Rendered = ObjectResult<(String, bool)>;

fn emit(
    page: &mut Pager,
    key: &str,
    display: &str,
    number: u64,
    line: Rendered,
    matched: bool,
) -> ObjectResult<()> {
    let (text, clipped) = line?;
    let sep = if matched { ':' } else { '-' };
    page.push(
        key,
        number,
        &format!("{display}{sep}{number}{sep} {text}"),
        matched,
        clipped,
    )
}

fn render(bytes: &[u8], newline: bool) -> Rendered {
    let text =
        std::str::from_utf8(bytes).map_err(|_| ObjectError::Invalid("grep line is not UTF-8"))?;
    let text = if newline {
        text.strip_suffix('\r').unwrap_or(text)
    } else {
        text
    };
    let mut units = 0;
    for (offset, c) in text.char_indices() {
        units += c.len_utf16();
        if units > 500 {
            return Ok((format!("{}... [truncated]", &text[..offset]), true));
        }
    }
    Ok((text.into(), false))
}

/// Preserve the original line bytes for regex matching; normalize CRLF only
/// for display. Binary objects don't contribute to the logical text view.
struct Lines {
    chunks: ObjectStream,
    pending: Bytes,
    line: Vec<u8>,
}
enum Next<'a> {
    Line(&'a [u8], bool),
    Eof,
    Binary,
}
impl Lines {
    fn new(chunks: ObjectStream) -> Self {
        Self {
            chunks,
            pending: Bytes::new(),
            line: Vec::new(),
        }
    }

    async fn has_binary_tail(&mut self) -> ObjectResult<bool> {
        // The pending chunk was already checked by `next`.
        while let Some(chunk) = self.chunks.next().await.transpose()? {
            if chunk.contains(&0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn next(&mut self) -> ObjectResult<Next<'_>> {
        self.line.clear();
        loop {
            if self.pending.is_empty() {
                match self.chunks.next().await.transpose()? {
                    Some(chunk) if chunk.contains(&0) => return Ok(Next::Binary),
                    Some(chunk) => self.pending = chunk,
                    None if self.line.is_empty() => return Ok(Next::Eof),
                    None => return Ok(Next::Line(&self.line, false)),
                }
            }
            let eol = self.pending.iter().position(|&c| c == b'\n');
            let end = eol.unwrap_or(self.pending.len());
            if self.line.len() + end > MAX_LINE_BYTES {
                return Err(ObjectError::Limit);
            }
            self.line.extend_from_slice(&self.pending.split_to(end));
            if eol.is_some() {
                let _ = self.pending.split_to(1);
                return Ok(Next::Line(&self.line, true));
            }
        }
    }
}

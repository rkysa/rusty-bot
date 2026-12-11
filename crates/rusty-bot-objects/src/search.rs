use crate::{
    IoBudget, ObjectError, ObjectList, ObjectMetadata, ObjectResult, Objects, TextLines,
    MAX_OBJECT_BYTES,
};
use futures::future::join_all;
use globset::GlobBuilder;
use regex::{bytes, Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

const MAX_PATTERN_BYTES: usize = 1024;
const REGEX_MEMORY_BYTES: usize = 512 * 1024;
pub const MAX_SEARCH_PAGES: usize = 128;
const SNIPPET_BYTES: usize = 384;

/// Key globs are relative to the whole opaque key, not a local filesystem.
/// `*` does not cross `/`; use `**` for recursive matches.
#[derive(Clone, Debug)]
pub struct ObjectFilter {
    glob: Option<bytes::Regex>,
    min_size: Option<u64>,
    max_size: Option<u64>,
    content_type: Option<String>,
}
impl ObjectFilter {
    pub fn new(
        glob: Option<&str>,
        min_size: Option<u64>,
        max_size: Option<u64>,
        content_type: Option<&str>,
    ) -> ObjectResult<Self> {
        if matches!((min_size, max_size), (Some(min), Some(max)) if min > max)
            || content_type
                .is_some_and(|s| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
        {
            return Err(ObjectError::Invalid("metadata filter"));
        }
        let glob = glob
            .map(|value| {
                if value.is_empty() || value.len() > MAX_PATTERN_BYTES {
                    return Err(ObjectError::Invalid("object glob"));
                }
                let invalid = ObjectError::Invalid("object glob");
                let glob = GlobBuilder::new(value)
                    .literal_separator(true)
                    .backslash_escape(true)
                    .build()
                    .map_err(|_| invalid.clone())?;
                // Match key bytes directly, without treating '\\' as a path
                // separator on Windows. Refuse regex compilation errors.
                bytes::RegexBuilder::new(glob.regex())
                    .size_limit(REGEX_MEMORY_BYTES)
                    .dfa_size_limit(REGEX_MEMORY_BYTES)
                    .build()
                    .map_err(|_| invalid)
            })
            .transpose()?;
        Ok(Self {
            glob,
            min_size,
            max_size,
            content_type: content_type.map(str::to_owned),
        })
    }

    pub fn matches(&self, metadata: &ObjectMetadata) -> bool {
        self.glob
            .as_ref()
            .is_none_or(|glob| glob.is_match(metadata.key.as_bytes()))
            && self.min_size.is_none_or(|size| size <= metadata.size)
            && self.max_size.is_none_or(|size| metadata.size <= size)
            && self
                .content_type
                .as_ref()
                .is_none_or(|kind| metadata.content_type.as_ref() == Some(kind))
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchLimits {
    pub max_pages: usize,
    pub max_candidates: usize,
    pub max_objects: usize,
    pub max_bytes: u64,
    pub max_object_bytes: u64,
    pub max_matches: usize,
    /// Sum of the serialized match records (the outer report is separate).
    pub max_result_bytes: usize,
    pub concurrency: usize,
}
impl Default for SearchLimits {
    fn default() -> Self {
        Self {
            max_pages: MAX_SEARCH_PAGES,
            max_candidates: 256,
            max_objects: 64,
            max_bytes: 16 * 1024 * 1024,
            max_object_bytes: 2 * 1024 * 1024,
            max_matches: 40,
            max_result_bytes: 24 * 1024,
            concurrency: 4,
        }
    }
}
impl SearchLimits {
    fn validate(self) -> ObjectResult<()> {
        if !(1..=MAX_SEARCH_PAGES).contains(&self.max_pages)
            || !(1..=1024).contains(&self.max_candidates)
            || !(1..=256).contains(&self.max_objects)
            || !(1..=MAX_OBJECT_BYTES).contains(&self.max_bytes)
            || !(1..=MAX_OBJECT_BYTES).contains(&self.max_object_bytes)
            || !(1..=256).contains(&self.max_matches)
            || !(1..=(32 * 1024)).contains(&self.max_result_bytes)
            || !(1..=8).contains(&self.concurrency)
        {
            return Err(ObjectError::Invalid("search limits"));
        }
        Ok(())
    }
}

/// Compile once, use the same matcher for all candidate objects.
pub struct SearchQuery {
    prefix: String,
    filter: ObjectFilter,
    regex: Regex,
    limits: SearchLimits,
}
impl SearchQuery {
    pub fn new(
        prefix: String,
        filter: ObjectFilter,
        pattern: &str,
        literal: bool,
        ignore_case: bool,
        limits: SearchLimits,
    ) -> ObjectResult<Self> {
        crate::io::validate_key(&prefix, true)?;
        limits.validate()?;
        if pattern.is_empty() || pattern.len() > MAX_PATTERN_BYTES {
            return Err(ObjectError::Invalid("search pattern"));
        }
        let pattern = if literal {
            regex::escape(pattern)
        } else {
            pattern.into()
        };
        let regex = RegexBuilder::new(&pattern)
            .case_insensitive(ignore_case)
            .size_limit(REGEX_MEMORY_BYTES)
            .dfa_size_limit(REGEX_MEMORY_BYTES)
            .build()
            .map_err(|_| ObjectError::Invalid("search pattern"))?;
        Ok(Self {
            prefix,
            filter,
            regex,
            limits,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SearchMatch {
    pub key: String,
    pub line: u64,
    /// One-based UTF-8 byte column of the first match on the line.
    pub column: usize,
    pub snippet: String,
    pub snippet_truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchStop {
    CandidateLimit,
    PageLimit,
    ObjectLimit,
    ByteLimit,
    ResultLimit,
    ObjectTooLarge,
    LineLimit,
    NonText,
    ReadFailure,
    ListingChanged,
    Deadline,
}

#[derive(Debug, Default, Serialize)]
pub struct SearchReport {
    pub matches: Vec<SearchMatch>,
    pub complete: bool,
    pub stops: BTreeSet<SearchStop>,
    /// Listing requests attempted, including empty pages.
    pub pages_attempted: usize,
    pub candidates: usize,
    pub objects_attempted: usize,
    pub bytes_fetched: u64,
    #[serde(skip)]
    result_bytes: usize,
}

impl Objects {
    pub async fn search_text(
        &self,
        query: &SearchQuery,
        budget: &IoBudget,
    ) -> ObjectResult<SearchReport> {
        let mut report = SearchReport::default();
        let mut cursor = None;
        let mut cursors = HashSet::new();
        let mut keys = HashSet::new();
        'pages: loop {
            let remaining = query.limits.max_candidates - report.candidates;
            if remaining == 0 {
                report.stops.insert(SearchStop::CandidateLimit);
                break;
            }
            if report.pages_attempted == query.limits.max_pages {
                report.stops.insert(SearchStop::PageLimit);
                break;
            }
            report.pages_attempted += 1;
            let page = match self
                .list_page(
                    ObjectList {
                        prefix: query.prefix.clone(),
                        limit: remaining.min(64),
                        cursor,
                    },
                    budget,
                )
                .await
            {
                Ok(page) => page,
                Err(ObjectError::Timeout) => {
                    report.stops.insert(SearchStop::Deadline);
                    break;
                }
                Err(error) => return Err(error),
            };
            report.candidates += page.entries.len();
            let mut batch = Vec::new();
            let mut reserved = 0u64;
            for item in page.entries {
                if !keys.insert(item.key.clone()) {
                    report.stops.insert(SearchStop::ListingChanged);
                    continue;
                }
                if !query.filter.matches(&item) {
                    continue;
                }
                if item.size > query.limits.max_object_bytes {
                    report.stops.insert(SearchStop::ObjectTooLarge);
                    continue;
                }
                let limits = query.limits;
                if batch.len() == limits.concurrency
                    || report.objects_attempted + batch.len() == limits.max_objects
                    || item.size + reserved > limits.max_bytes - report.bytes_fetched
                {
                    if run_batch(self, query, budget, &mut report, std::mem::take(&mut batch))
                        .await?
                    {
                        break 'pages;
                    }
                    reserved = 0;
                }
                if report.objects_attempted == limits.max_objects {
                    report.stops.insert(SearchStop::ObjectLimit);
                    break 'pages;
                }
                if item.size > limits.max_bytes - report.bytes_fetched {
                    report.stops.insert(SearchStop::ByteLimit);
                    continue;
                }
                reserved += item.size;
                batch.push(item);
            }
            if run_batch(self, query, budget, &mut report, batch).await? {
                break;
            }
            match page.next_cursor {
                None => {
                    report.complete = report.stops.is_empty();
                    return Ok(report);
                }
                Some(next) if cursors.insert(next.clone()) => cursor = Some(next),
                Some(_) => {
                    report.stops.insert(SearchStop::ListingChanged);
                    break;
                }
            }
        }
        Ok(report)
    }
}

async fn run_batch(
    objects: &Objects,
    query: &SearchQuery,
    budget: &IoBudget,
    report: &mut SearchReport,
    batch: Vec<ObjectMetadata>,
) -> ObjectResult<bool> {
    report.objects_attempted += batch.len();
    // At most `concurrency` readers; every read reserves its listed size before
    // dispatch. If a key grows, open refuses it rather than overspending.
    for scan in join_all(
        batch
            .iter()
            .map(|item| scan_object(objects, item, query, budget)),
    )
    .await
    {
        let scan = scan?;
        report.bytes_fetched += scan.bytes_fetched;
        if let Some(stop) = scan.stop {
            report.stops.insert(stop);
        }
        for (item, size) in scan.matches {
            if report.matches.len() == query.limits.max_matches
                || size > query.limits.max_result_bytes - report.result_bytes
            {
                report.stops.insert(SearchStop::ResultLimit);
                break;
            }
            report.matches.push(item);
            report.result_bytes += size;
        }
    }
    Ok(report.stops.contains(&SearchStop::Deadline)
        || report.stops.contains(&SearchStop::ResultLimit))
}

#[derive(Default)]
struct Scan {
    matches: Vec<(SearchMatch, usize)>,
    bytes_fetched: u64,
    stop: Option<SearchStop>,
}

async fn scan_object(
    objects: &Objects,
    listed: &ObjectMetadata,
    query: &SearchQuery,
    budget: &IoBudget,
) -> ObjectResult<Scan> {
    let mut scan = Scan::default();
    let object = match objects.open(&listed.key, listed.size, budget).await {
        Ok(object) => object,
        Err(ObjectError::Cancelled) => return Err(ObjectError::Cancelled),
        Err(ObjectError::Timeout) => {
            scan.stop = Some(SearchStop::Deadline);
            return Ok(scan);
        }
        Err(ObjectError::Limit | ObjectError::NotFound) => {
            scan.stop = Some(SearchStop::ListingChanged);
            return Ok(scan);
        }
        Err(error @ ObjectError::Unsupported) => return Err(error),
        Err(_) => {
            scan.stop = Some(SearchStop::ReadFailure);
            return Ok(scan);
        }
    };
    if object.metadata != *listed || !query.filter.matches(&object.metadata) {
        scan.stop = Some(SearchStop::ListingChanged);
        return Ok(scan);
    }
    let mut lines = TextLines::new(object.chunks, budget.clone());
    let mut result_bytes = 0;
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(ObjectError::Cancelled) => return Err(ObjectError::Cancelled),
            Err(error) => {
                scan.stop = Some(match error {
                    ObjectError::Timeout => SearchStop::Deadline,
                    ObjectError::Limit => SearchStop::LineLimit,
                    ObjectError::Invalid(_) => {
                        scan.matches.clear();
                        SearchStop::NonText
                    }
                    _ => SearchStop::ReadFailure,
                });
                break;
            }
        };
        let Some(matched) = query.regex.find(&line.text) else {
            continue;
        };
        let position = matched.start();
        let (snippet, snippet_truncated) = excerpt(&line.text, position);
        let item = SearchMatch {
            key: listed.key.clone(),
            line: line.number,
            column: position + 1,
            snippet,
            snippet_truncated,
        };
        let size = serde_json::to_vec(&item)
            .map_err(|_| ObjectError::Unavailable)?
            .len();
        if scan.matches.len() == query.limits.max_matches
            || size > query.limits.max_result_bytes - result_bytes
        {
            scan.stop = Some(SearchStop::ResultLimit);
            break;
        }
        result_bytes += size;
        scan.matches.push((item, size));
    }
    scan.bytes_fetched = lines.bytes_fetched();
    Ok(scan)
}

fn excerpt(text: &str, position: usize) -> (String, bool) {
    let mut start = position.saturating_sub(SNIPPET_BYTES / 4);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    let mut end = (start + SNIPPET_BYTES).min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[start..end].into(), start > 0 || end < text.len())
}

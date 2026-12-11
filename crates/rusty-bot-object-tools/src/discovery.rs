//! Search over logical slash-separated keys. The file-tool crate owns the
//! public requests and formatting; this adapter owns enumeration and scanning.
mod catalog;
mod grep;
mod ignores;
mod pager;

use super::files::{directory_prefix, file_error, file_key, ObjectFiles};
use catalog::Catalog;
use globset::GlobBuilder;
use ignores::{IgnoreKind, Traversal};
use pager::{Pager, RowOrder};
use regex::bytes;
use rusty_bot_file_tools::safe_file_error;
use rusty_bot_objects::{ObjectError, ObjectResult};
use rusty_bot_workspace::{
    FileError, FileErrorCode, FindQuery, ListQuery, SearchPage, SearchRequest,
};
use serde_json::json;
use std::collections::BTreeSet;

pub(super) use catalog::logical_entry;
const MAX_PATTERN_BYTES: usize = 4096;
const PATTERN_MEMORY: usize = 1024 * 1024;

pub(super) async fn search(
    files: &ObjectFiles,
    request: SearchRequest,
) -> Result<SearchPage, FileError> {
    let path = match &request {
        SearchRequest::List(q) => q.root.clone(),
        SearchRequest::Find(q) => q.root.clone(),
        SearchRequest::Grep(q) => q.root.clone(),
    };
    let root = file_key(&path)?;
    files.require_parents(&root, &path).await?;
    let result = window(files, &root, request).await;
    result.map_err(|e| match e {
        // A file root is valid for grep, but not for ls or find.
        ObjectError::Invalid("search root is a file") => {
            safe_file_error(FileErrorCode::NotDirectory, &path)
        }
        known => file_error(known, &path),
    })
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Continuation {
    scope: String,
    token: Option<String>,
    row: Option<String>,
    found: bool,
}
fn cursor(q: &mut SearchRequest) -> &mut Option<String> {
    match q {
        SearchRequest::List(q) => &mut q.cursor,
        SearchRequest::Find(q) => &mut q.cursor,
        SearchRequest::Grep(q) => &mut q.cursor,
    }
}
async fn window(
    files: &ObjectFiles,
    root: &str,
    mut query: SearchRequest,
) -> ObjectResult<SearchPage> {
    use sha2::{Digest, Sha256};
    let input = cursor(&mut query).take();
    *match &mut query {
        SearchRequest::List(q) => &mut q.root,
        SearchRequest::Find(q) => &mut q.root,
        SearchRequest::Grep(q) => &mut q.root,
    } = root.into();
    let scope = format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(2, &files.scope, &query)).map_err(|_| ObjectError::Unavailable)?
        )
    );
    let invalid = ObjectError::Invalid("search continuation");
    let mut c = match input {
        None => Continuation {
            scope,
            token: None,
            row: None,
            found: false,
        },
        Some(input) if input.len() <= 32 * 1024 => {
            let c: Continuation = serde_json::from_str(&input).map_err(|_| invalid.clone())?;
            if c.scope != scope || !rusty_bot_objects::adapter::valid_cursor(&c.token) {
                return Err(invalid);
            }
            c
        }
        Some(_) => return Err(invalid),
    };
    *cursor(&mut query) = c.row.take();
    let file = !root.is_empty() && files.metadata(root).await?.is_some();
    let catalog = if file {
        None
    } else {
        Some(Catalog::load(files, root, c.token.clone(), c.found).await?)
    };
    let dir = || {
        catalog
            .as_ref()
            .ok_or(ObjectError::Invalid("search root is a file"))
    };
    let mut result = match query {
        SearchRequest::List(q) => list(files, root, q, dir()?).await?,
        SearchRequest::Find(q) => find(files, root, q, dir()?).await?,
        SearchRequest::Grep(q) => grep::search(files, root, q, catalog.as_ref()).await?,
    };
    if let Some(row) = result.next_cursor.take() {
        c.row = Some(row);
    } else if let Some(cat) = catalog.filter(|cat| cat.next.is_some()) {
        c.token = cat.next;
        c.found = cat.found;
    } else {
        return Ok(result);
    }
    result.next_cursor = Some(serde_json::to_string(&c).map_err(|_| ObjectError::Unavailable)?);
    result.has_more = true;
    Ok(result)
}

async fn list(
    files: &ObjectFiles,
    root: &str,
    query: ListQuery,
    catalog: &Catalog,
) -> ObjectResult<SearchPage> {
    let mut page = Pager::new(
        &json!([
            "object_file_v1",
            files.scope,
            "ls",
            root,
            query.include_hidden,
            query.limit,
            query.byte_cap
        ]),
        query.cursor,
        query.limit,
        query.byte_cap,
        RowOrder::Lexical,
    )?;
    let prefix = directory_prefix(root);
    for (key, node) in catalog.entries() {
        let relative = key.strip_prefix(&prefix).expect("child of search root");
        if relative.contains('/') || (!query.include_hidden && relative.starts_with('.')) {
            continue;
        }
        if !catalog.emits(files, key, node).await? {
            continue;
        }
        if node.is_dir() {
            page.push(relative, 0, &format!("{relative}/"), true, false)?;
        } else {
            page.push(relative, 0, relative, true, false)?;
        }
        if page.has_more() {
            break;
        }
    }
    page.finish()
}

async fn find(
    files: &ObjectFiles,
    root: &str,
    query: FindQuery,
    catalog: &Catalog,
) -> ObjectResult<SearchPage> {
    let mut page = Pager::new(
        &json!([
            "object_file_v1",
            files.scope,
            "find",
            root,
            query.pattern,
            query.limit,
            query.byte_cap
        ]),
        query.cursor,
        query.limit,
        query.byte_cap,
        RowOrder::Lexical,
    )?;
    let pattern = clean_pattern(&query.pattern)?;
    let pattern = if pattern.is_empty() { "*" } else { pattern };
    let absolute = pattern.starts_with('/');
    let whole_path = absolute || pattern.contains('/');
    let matcher = find_glob(pattern.trim_start_matches('/'))?;
    let mut traversal = Traversal::new(files, root, catalog, IgnoreKind::Find).await?;
    let prefix = directory_prefix(root);
    let mut matching = BTreeSet::new();
    for (key, node) in catalog.entries() {
        if !traversal.visit(key, node, None).await? {
            continue;
        }
        let relative = key.strip_prefix(&prefix).expect("child of search root");
        let candidate = if absolute {
            key
        } else if whole_path {
            relative
        } else {
            name(relative)
        };
        if matcher.is_match(candidate.as_bytes()) && catalog.emits(files, key, node).await? {
            let row = if node.is_dir() {
                format!("{relative}/")
            } else {
                relative.into()
            };
            matching.insert(row);
        }
    }
    for row in matching {
        page.push(&row, 0, &row, true, false)?;
        if page.has_more() {
            break;
        }
    }
    page.finish()
}

fn name(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

fn parent(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(parent, _)| parent)
}

fn clean_pattern(raw: &str) -> ObjectResult<&str> {
    if raw.len() > MAX_PATTERN_BYTES || raw.contains('\0') {
        return Err(ObjectError::Invalid("search pattern"));
    }
    let mut pattern = raw;
    while let Some(rest) = pattern.strip_prefix("./") {
        pattern = rest;
    }
    Ok(pattern)
}

fn find_glob(pattern: &str) -> ObjectResult<bytes::Regex> {
    let invalid = ObjectError::Invalid("find glob");
    let glob = GlobBuilder::new(pattern)
        .literal_separator(true)
        .backslash_escape(true)
        .case_insensitive(!pattern.chars().any(char::is_uppercase))
        .build()
        .map_err(|_| invalid.clone())?;
    bytes::RegexBuilder::new(glob.regex())
        .size_limit(PATTERN_MEMORY)
        .dfa_size_limit(PATTERN_MEMORY)
        .build()
        .map_err(|_| invalid)
}

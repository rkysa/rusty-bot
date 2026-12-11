//! The v2 filesystem SDK exposes nextCursor but no matching request parameter.
//! Issue just this GET with the same verified filesystem grant. Never treat a cursor as a URL.
use super::*;
use reqwest::header::{ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAX_TOKEN: usize = 4096;
#[derive(serde::Serialize, Deserialize)]
struct Cursor {
    scope: String,
    token: Option<String>,
    offset: usize,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Page {
    Flat(Vec<Entry>),
    Paged {
        items: Vec<Entry>,
        #[serde(rename = "nextCursor")]
        next: Option<String>,
    },
}
#[derive(Deserialize)]
struct Entry {
    name: String,
    path: String,
    #[serde(rename = "isDir")]
    is_dir: bool,
}
fn valid_token(t: &str) -> bool {
    !t.is_empty() && t.len() <= MAX_TOKEN && !t.chars().any(char::is_control)
}

impl DaytonaSandbox {
    async fn entry_page(
        &self,
        path: &str,
        token: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<(Vec<Entry>, Option<String>), FileErrorCode> {
        bounded(self.client.config.timeout, cancel, async {
            let fs = self.filesystem(cancel).await?;
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .retry(reqwest::retry::never())
                .build()
                .map_err(|_| FileErrorCode::Unknown)?;
            let mut req = http
                .get(format!("{}/files", fs.endpoint().trim_end_matches('/')))
                .bearer_auth(fs.expose_access_token())
                .header("X-Daytona-Source", "rusty-bot-daytona")
                .header("Accept", "application/json")
                .header(ACCEPT_ENCODING, "identity")
                .query(&[("path", path)]);
            if let Some(t) = token {
                if !valid_token(t) {
                    return Err(FileErrorCode::Invalid);
                }
                req = req.query(&[("cursor", t)]);
            }
            let mut r = req.send().await.map_err(|_| FileErrorCode::Unknown)?;
            match r.status().as_u16() {
                200 => (),
                401 | 403 => return Err(FileErrorCode::PermissionDenied),
                404 => return Err(FileErrorCode::NotFound),
                400 => return Err(FileErrorCode::Invalid),
                _ => return Err(FileErrorCode::Unknown),
            }
            let mime = r
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|h| h.to_str().ok())
                .and_then(|h| h.split(';').next())
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if !(mime == "application/json" || mime.ends_with("+json"))
                || r.headers()
                    .get(CONTENT_ENCODING)
                    .is_some_and(|v| v != "identity")
            {
                return Err(FileErrorCode::Unknown);
            }
            let mut buf = Vec::new();
            while let Some(b) = r.chunk().await.map_err(|_| FileErrorCode::Unknown)? {
                if b.len() > MAX_METADATA.saturating_sub(buf.len()) {
                    return Err(FileErrorCode::Invalid);
                }
                buf.extend_from_slice(&b);
            }
            let (mut items, next) =
                match serde_json::from_slice(&buf).map_err(|_| FileErrorCode::Unknown)? {
                    Page::Flat(items) => (items, None),
                    Page::Paged { items, next } => (items, next.filter(|s| !s.is_empty())),
                };
            if next
                .as_deref()
                .is_some_and(|t| !valid_token(t) || Some(t) == token)
            {
                return Err(FileErrorCode::Unknown);
            }
            for e in &items {
                if e.name.is_empty()
                    || e.name == "."
                    || e.name == ".."
                    || e.name.contains('/')
                    || e.name.chars().any(char::is_control)
                    || e.path != format!("{}/{}", path.trim_end_matches('/'), e.name)
                {
                    return Err(FileErrorCode::Unknown);
                }
            }
            items.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            if items.windows(2).any(|w| w[0].name == w[1].name) {
                return Err(FileErrorCode::Unknown);
            }
            Ok((items, next))
        })
        .await
    }
    pub(super) async fn list_complete(
        &self,
        path: &str,
        limit: usize,
        c: &CancellationToken,
    ) -> Result<Vec<String>, FileError> {
        let p = Path::new(path);
        let resolved = self.path(p)?;
        bounded(self.client.config.timeout, c, async {
            let mut all = BTreeSet::new();
            let mut seen = BTreeSet::new();
            let mut token = None;
            loop {
                let (entries, next) = self.entry_page(&resolved, token.as_deref(), c).await?;
                for e in entries {
                    if !all.insert(e.name) {
                        return Err(FileErrorCode::Unknown);
                    }
                    if all.len() > limit {
                        return Err(FileErrorCode::Invalid);
                    }
                }
                match next {
                    None => break,
                    Some(t) if seen.insert(t.clone()) => token = Some(t),
                    _ => return Err(FileErrorCode::Unknown),
                }
            }
            Ok(all.into_iter().collect())
        })
        .await
        .map_err(|code| file_err(code, p))
    }
    pub(super) async fn list_search(
        &self,
        q: ListQuery,
        c: &CancellationToken,
    ) -> Result<SearchPage, FileError> {
        let path = self.path(&q.root)?;
        let invalid = || file_err(FileErrorCode::Invalid, &q.root);
        if q.limit == 0 || q.byte_cap == 0 {
            return Err(invalid());
        }
        let scope = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&(
                    self.client.config.control_plane.as_str(),
                    &self.id,
                    &path,
                    q.include_hidden,
                    q.limit,
                    q.byte_cap
                ))
                .map_err(|_| invalid())?
            )
        );
        let mut cursor = match q.cursor {
            Some(s) if s.len() <= 32 * 1024 => {
                let r: Cursor = serde_json::from_str(&s).map_err(|_| invalid())?;
                if r.scope != scope || r.token.as_deref().is_some_and(|t| !valid_token(t)) {
                    return Err(invalid());
                }
                r
            }
            Some(_) => return Err(invalid()),
            None => Cursor {
                scope,
                token: None,
                offset: 0,
            },
        };
        let (mut entries, next) = self
            .entry_page(&path, cursor.token.as_deref(), c)
            .await
            .map_err(|code| file_err(code, &q.root))?;
        entries.retain(|e| q.include_hidden || !e.name.starts_with('.'));
        if cursor.offset > entries.len() {
            return Err(invalid());
        }
        let mut lines = Vec::new();
        let mut used = 0;
        let mut clipped = false;
        for entry in &entries[cursor.offset..] {
            if lines.len() == q.limit {
                break;
            }
            let line = if entry.is_dir {
                format!("{}/", entry.name)
            } else {
                entry.name.clone()
            };
            let need = line.len() + usize::from(!lines.is_empty());
            if need > q.byte_cap.saturating_sub(used) {
                if lines.is_empty() {
                    return Err(invalid());
                }
                clipped = true;
                break;
            }
            used += need;
            lines.push(line);
            cursor.offset += 1;
        }
        let more = if cursor.offset < entries.len() {
            true
        } else {
            cursor.token = next;
            cursor.offset = 0;
            cursor.token.is_some()
        };
        Ok(SearchPage {
            matched: lines.len() as u64,
            lines,
            next_cursor: more
                .then(|| serde_json::to_string(&cursor))
                .transpose()
                .map_err(|_| invalid())?,
            has_more: more,
            truncated_bytes: clipped,
            truncated_lines: false,
            output_totals: None,
        })
    }
}

use super::{tree, Entry, FsError, FsResult};
use rusty_bot_objects::{ArtifactIo, IoBudget, ObjectList, MAX_KEY_BYTES};
use std::collections::{BTreeMap, VecDeque};

// Bound the live index needed to deduplicate unordered prefix listings, not
// the total number of pages a script may walk or directories it may reopen.
const DIRECTORY_INDEX_BYTES: usize = 4 * 1024 * 1024;

pub(super) enum Directory {
    Scratch(VecDeque<Entry>),
    Stored(StoredDirectory),
}

impl Directory {
    pub async fn next(&mut self, io: &ArtifactIo, budget: &IoBudget) -> FsResult<Option<Entry>> {
        match self {
            Self::Scratch(entries) => Ok(entries.pop_front()),
            Self::Stored(directory) => directory.next(io, budget).await,
        }
    }
}

pub(super) struct StoredDirectory {
    prefix: String,
    cursor: Option<String>,
    more: bool,
    exists: bool,
    seen: BTreeMap<String, bool>,
    seen_bytes: usize,
    ready: VecDeque<Entry>,
    error: Option<FsError>,
}

impl StoredDirectory {
    /// Verify a non-root folder exists, without exhausting its listing. The
    /// first page is retained so `opendir` does not fetch it a second time.
    pub async fn open(key: &str, io: &ArtifactIo, budget: &IoBudget) -> FsResult<Self> {
        let root = key.is_empty();
        let prefix = if root {
            String::new()
        } else {
            format!("{key}/")
        };
        if prefix.len() > MAX_KEY_BYTES {
            return Err(FsError::Missing);
        }
        let mut this = Self {
            prefix,
            cursor: None,
            more: true,
            exists: root,
            seen: BTreeMap::new(),
            seen_bytes: 0,
            ready: VecDeque::new(),
            error: None,
        };
        if root {
            this.ready.push_back(Entry::new(tree::SCRATCH, true));
        }
        while !this.exists && this.more {
            this.page(io, budget).await?;
        }
        if this.exists {
            Ok(this)
        } else {
            Err(FsError::Missing)
        }
    }

    async fn next(&mut self, io: &ArtifactIo, budget: &IoBudget) -> FsResult<Option<Entry>> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        while self.ready.is_empty() && self.more {
            if let Err(error) = self.page(io, budget).await {
                self.error = Some(error.clone());
                return Err(error);
            }
        }
        Ok(self.ready.pop_front())
    }

    async fn page(&mut self, io: &ArtifactIo, budget: &IoBudget) -> FsResult<()> {
        // A long traversal can contain pages with no visible children. Yield
        // even if an in-process backend always completes its page immediately.
        tokio::task::yield_now().await;
        let page = io
            .objects()
            .list_page(
                ObjectList {
                    prefix: self.prefix.clone(),
                    cursor: self.cursor.clone(),
                    limit: 16,
                },
                budget,
            )
            .await?;
        self.more = page.next_cursor.is_some();
        self.cursor = page.next_cursor;
        for item in page.entries {
            let Some((key, kind)) = tree::stored_key(&item.key, item.size) else {
                continue;
            };
            self.exists = true;
            if item.key == self.prefix {
                // A marker is proof of the folder, but not one of its children.
                continue;
            }
            let rest = key.strip_prefix(&self.prefix).ok_or(FsError::Invalid)?;
            let (name, directory) = rest
                .split_once('/')
                .map_or((rest, kind.directory()), |(name, _)| (name, true));
            if let Some(previous) = self.seen.get(name) {
                if *previous != directory {
                    return Err(FsError::Ambiguous);
                }
            } else {
                let bytes = name.len() + 64; // name plus conservative index overhead
                if bytes > DIRECTORY_INDEX_BYTES - self.seen_bytes {
                    return Err(FsError::Limit);
                }
                self.seen_bytes += bytes;
                self.seen.insert(name.into(), directory);
                self.ready.push_back(Entry::new(name, directory));
            }
        }
        Ok(())
    }
}

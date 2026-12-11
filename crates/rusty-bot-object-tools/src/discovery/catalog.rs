use super::{directory_prefix, file_key, ObjectFiles};
use rusty_bot_objects::{ObjectError, ObjectList, ObjectMetadata, ObjectResult, MAX_PAGE_ENTRIES};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Node {
    File,
    Directory,
}
impl Node {
    pub fn is_dir(self) -> bool {
        self == Self::Directory
    }
}
/// Non-canonical opaque keys must never create an alias or phantom directory.
pub(crate) fn logical_entry(entry: &ObjectMetadata) -> Option<(&str, Node)> {
    let (key, node) = match entry.key.strip_suffix('/') {
        Some(key) if entry.size == 0 => (key, Node::Directory),
        Some(_) => return None,
        None => (entry.key.as_str(), Node::File),
    };
    (!key.is_empty() && file_key(Path::new(key)).as_deref() == Ok(key)).then_some((key, node))
}
/// One native page plus its inferred ancestors. No run-sized key set, shared
/// worker cache or side effects are needed to resume on a different worker.
pub(super) struct Catalog {
    nodes: BTreeMap<String, Node>,
    physical: HashSet<String>,
    pub next: Option<String>,
    pub complete: bool,
    pub found: bool,
}
impl Catalog {
    pub async fn load(
        files: &ObjectFiles,
        root: &str,
        token: Option<String>,
        found: bool,
    ) -> ObjectResult<Self> {
        let prefix = directory_prefix(root);
        if prefix.len() > rusty_bot_objects::MAX_KEY_BYTES {
            return Err(ObjectError::NotFound);
        }
        let first = token.is_none();
        let p = files
            .objects
            .list_page(
                ObjectList {
                    prefix: prefix.clone(),
                    limit: MAX_PAGE_ENTRIES,
                    cursor: token,
                },
                &files.budget,
            )
            .await?;
        let mut c = Self {
            nodes: BTreeMap::new(),
            physical: HashSet::new(),
            complete: first && p.next_cursor.is_none(),
            next: p.next_cursor,
            found: found || root.is_empty(),
        };
        for e in p.entries {
            files.budget.check()?;
            let Some((key, node)) = logical_entry(&e) else {
                continue;
            };
            c.found = true;
            if key != root {
                let relative = key.strip_prefix(&prefix).ok_or(ObjectError::Unavailable)?;
                for (i, _) in relative.match_indices('/') {
                    c.insert(&key[..prefix.len() + i], Node::Directory)?;
                }
                c.insert(key, node)?;
            }
            c.physical.insert(e.key);
        }
        if !c.found && c.next.is_none() {
            return Err(ObjectError::NotFound);
        }
        Ok(c)
    }
    fn insert(&mut self, key: &str, node: Node) -> ObjectResult<()> {
        if self
            .nodes
            .insert(key.into(), node)
            .is_some_and(|n| n != node)
        {
            return Err(ObjectError::Invalid("ambiguous object file path"));
        }
        Ok(())
    }
    pub fn entries(&self) -> impl Iterator<Item = (&str, Node)> {
        self.nodes.iter().map(|(k, n)| (k.as_str(), *n))
    }
    pub fn get(&self, key: &str) -> Option<Node> {
        self.nodes.get(key).copied()
    }
    /// ObjectStorage does not promise lexical order. Only the window containing
    /// the first addressable physical witness of a directory may emit that directory.
    pub async fn emits(&self, files: &ObjectFiles, key: &str, node: Node) -> ObjectResult<bool> {
        if self.complete || !node.is_dir() {
            return Ok(true);
        }
        if files.metadata(key).await?.is_some() {
            return Err(ObjectError::Invalid("ambiguous object file path"));
        }
        Ok(files
            .first_descendant(key)
            .await?
            .is_some_and(|key| self.physical.contains(&key)))
    }
}

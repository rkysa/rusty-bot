//! Apply workspace-local ignore rules over object paths, without filesystem I/O.
use super::catalog::Node;
use super::{directory_prefix, parent, Catalog, ObjectFiles, MAX_PATTERN_BYTES};
use futures::StreamExt;
use ignore::{
    gitignore::{Gitignore, GitignoreBuilder},
    overrides::Override,
};
use rusty_bot_objects::{ObjectError, ObjectResult};
use std::collections::{BTreeMap, HashSet};

const RULE_BYTES: u64 = 32 * 1024;
const MAX_RULE_LINES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IgnoreKind {
    Find,
    Grep,
}

#[derive(Default)]
struct Rules {
    fd: Option<Gitignore>,
    common: Option<Gitignore>,
    git: Option<Gitignore>,
    repo_exclude: Option<Gitignore>,
    git_root: bool,
}

pub(super) struct Traversal<'a> {
    files: &'a ObjectFiles,
    catalog: &'a Catalog,
    prefix: String,
    kind: IgnoreKind,
    directories: BTreeMap<String, Rules>,
    blocked: HashSet<&'a str>,
    git_outside_repo: bool,
}

impl<'a> Traversal<'a> {
    pub async fn new(
        files: &'a ObjectFiles,
        root: &str,
        catalog: &'a Catalog,
        kind: IgnoreKind,
    ) -> ObjectResult<Self> {
        let mut walker = Self {
            files,
            catalog,
            prefix: directory_prefix(root),
            kind,
            directories: BTreeMap::new(),
            blocked: HashSet::new(),
            git_outside_repo: false,
        };
        let mut chain: Vec<_> = ancestors(root).collect();
        if !root.is_empty() {
            chain.insert(0, root);
        }
        for dir in chain.iter().rev().copied() {
            let prefix = directory_prefix(dir);
            let outside = dir != root;
            let marker = format!("{prefix}.git");
            let git_root = if outside || !catalog.complete {
                files.metadata(&marker).await?.is_some() || files.has_descendant(&marker).await?
            } else {
                catalog.get(&marker).is_some()
            };
            if git_root {
                walker.directories.entry(dir.into()).or_default().git_root = true;
            }
        }
        // Daytona fd uses --no-require-git when its search root is not in a repo.
        walker.git_outside_repo = kind == IgnoreKind::Find && walker.directories.is_empty();
        for dir in chain.into_iter().rev() {
            walker.load(dir, dir != root).await?;
        }
        Ok(walker)
    }

    /// Parents are visited before their children, even if a directory doesn't
    /// match the requested name glob. A child cannot reinclude a pruned parent.
    pub async fn visit(
        &mut self,
        key: &'a str,
        node: Node,
        overrides: Option<&Override>,
    ) -> ObjectResult<bool> {
        self.files.budget.check()?;
        let relative = key
            .strip_prefix(&self.prefix)
            .ok_or(ObjectError::Unavailable)?;
        let decision = overrides.map(|rules| rules.matched(relative, node.is_dir()));
        let excluded = self.blocked.contains(parent(key))
            || match decision {
                Some(hit) if hit.is_whitelist() => false,
                Some(hit) if hit.is_ignore() => true,
                _ => self.ignored(key, node.is_dir()),
            };
        if node.is_dir() {
            if excluded {
                self.blocked.insert(key);
            } else {
                self.load(key, false).await?;
            }
        }
        Ok(!excluded)
    }

    fn ignored(&self, key: &str, is_dir: bool) -> bool {
        let mut fd = None;
        let mut common = None;
        let mut git = None;
        let mut git_boundary = false;
        let mut git_allowed = self.git_outside_repo;
        for dir in ancestors(key) {
            let Some(rules) = self.directories.get(dir) else {
                continue;
            };
            if fd.is_none() {
                fd = matches(&rules.fd, key, is_dir);
            }
            if common.is_none() {
                common = matches(&rules.common, key, is_dir);
            }
            if !git_boundary {
                if git.is_none() {
                    git = matches(&rules.git, key, is_dir);
                }
                if rules.git_root {
                    git_allowed = true;
                    git = git.or_else(|| matches(&rules.repo_exclude, key, is_dir));
                    git_boundary = true;
                }
            }
        }
        fd.or(common)
            .or(if git_allowed { git } else { None })
            .unwrap_or(false)
    }

    async fn load(&mut self, dir: &str, outside: bool) -> ObjectResult<()> {
        let prefix = directory_prefix(dir);
        // Non-root descendant markers are already in the bounded catalog.
        let marker = format!("{prefix}.git");
        let git_root = self.catalog.get(&marker).is_some()
            || (!self.catalog.complete
                && (self.files.metadata(&marker).await?.is_some()
                    || self.files.has_descendant(&marker).await?))
            || self
                .directories
                .get(dir)
                .is_some_and(|rules| rules.git_root);
        let fd = if self.kind == IgnoreKind::Find {
            self.read(dir, ".fdignore", outside).await?
        } else {
            None
        };
        let common = self.read(dir, ".ignore", outside).await?;
        // Read only workspace-local rules. Never resolve a Git directory
        // pointer, or load the worker's global Git/fd configuration.
        let git_active = git_root
            || self.git_outside_repo
            || ancestors(dir).any(|parent| {
                self.directories
                    .get(parent)
                    .is_some_and(|rules| rules.git_root)
            });
        let git = if git_active {
            self.read(dir, ".gitignore", outside).await?
        } else {
            None
        };
        let repo_exclude = if git_root {
            self.read(dir, ".git/info/exclude", outside).await?
        } else {
            None
        };
        if git_root || fd.is_some() || common.is_some() || git.is_some() {
            self.directories.insert(
                dir.into(),
                Rules {
                    fd,
                    common,
                    git,
                    repo_exclude,
                    git_root,
                },
            );
        }
        Ok(())
    }

    async fn read(
        &mut self,
        dir: &str,
        name: &str,
        outside: bool,
    ) -> ObjectResult<Option<Gitignore>> {
        let key = format!("{}{name}", directory_prefix(dir));
        let exists = if outside || !self.catalog.complete {
            self.files.metadata(&key).await?.is_some()
        } else {
            self.catalog.get(&key) == Some(Node::File)
        };
        if !exists {
            return Ok(None);
        }
        let mut read = self
            .files
            .objects
            .open(&key, RULE_BYTES, &self.files.budget)
            .await?;
        let mut buffer = Vec::new();
        while let Some(chunk) = read.chunks.next().await {
            buffer.extend_from_slice(&chunk?);
        }
        let invalid = ObjectError::Invalid("ignore rules");
        let text = std::str::from_utf8(&buffer)
            .map_err(|_| invalid.clone())?
            .trim_start_matches('\u{feff}');
        let mut builder = GitignoreBuilder::new(dir);
        let mut rule_lines = 0;
        for line in text.lines() {
            self.files.budget.check()?;
            if line.trim().is_empty() || line.starts_with('#') {
                continue;
            }
            rule_lines += 1;
            if rule_lines > MAX_RULE_LINES || line.len() > MAX_PATTERN_BYTES {
                return Err(ObjectError::Limit);
            }
            builder.add_line(None, line).map_err(|_| invalid.clone())?;
        }
        Ok(Some(builder.build().map_err(|_| invalid)?))
    }
}

fn ancestors(key: &str) -> impl Iterator<Item = &str> {
    std::iter::successors(Some(parent(key)), |dir| {
        (!dir.is_empty()).then(|| parent(dir))
    })
}

fn matches(rule: &Option<Gitignore>, key: &str, is_dir: bool) -> Option<bool> {
    let matched = rule.as_ref()?.matched(key, is_dir);
    (!matched.is_none()).then(|| matched.is_ignore())
}

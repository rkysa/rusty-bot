//! Preserve instructions actually delivered to the model across an active-turn cut.
use super::SKILLS_TOOL;
use crate::{ContentBlock, ConversationMessage, HistoryEntry};
use rusty_bot_session::StoredTurn;
use rusty_bot_skills::valid_skill_name;
use serde::Deserialize;
use std::collections::BTreeSet;

pub(super) const DETAIL: &str = "skill_instructions";

pub(super) fn is_instruction_path(path: Option<&str>) -> bool {
    path.unwrap_or("SKILL.md") == "SKILL.md"
}

#[derive(Deserialize)]
struct ReadPage<'a> {
    path: &'a str,
    offset: usize,
    text: std::borrow::Cow<'a, str>,
}

fn instruction_read(entry: &HistoryEntry) -> Option<(&str, ReadPage<'_>)> {
    let ConversationMessage::Tool {
        name,
        content,
        is_error: false,
        ..
    } = &entry.message
    else {
        return None;
    };
    if name != SKILLS_TOOL {
        return None;
    }
    let skill = entry.metadata.get("tool_details")?.get(DETAIL)?.as_str()?;
    if !valid_skill_name(skill) {
        return None;
    }
    let [ContentBlock::Text { text }] = content.as_slice() else {
        return None;
    };
    // Use the presented result, not raw arguments or a second read of the bundle.
    let page: ReadPage<'_> = serde_json::from_str(text).ok()?;
    (is_instruction_path(Some(page.path)) && page.offset > 0 && !page.text.is_empty())
        .then_some((skill, page))
}

/// Include successfully presented instruction pages from the removed prefix,
/// without orphaning tool calls or modifying canonical history. An identical
/// page already in the suffix is not projected again.
pub(crate) fn retain_active_reads(turn: &StoredTurn, skip: usize) -> Vec<HistoryEntry> {
    let (removed, retained) = turn.steps.split_at(skip);
    let mut seen: BTreeSet<_> = retained
        .iter()
        .filter_map(instruction_read)
        .map(|(skill, page)| (skill, page.offset, page.text))
        .collect();
    removed
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let (skill, page) = instruction_read(entry)?;
            let key = (skill, page.offset, page.text);
            if seen.contains(&key) {
                return None;
            }
            let message = ConversationMessage::user(format!(
                "Developer-registered skill {skill}, SKILL.md from line {}, read earlier in this turn (does not grant permissions):\n{}",
                key.1, key.2
            ));
            seen.insert(key);
            Some(HistoryEntry::completed(
                format!("turn:{}:skill:{skill}:{index}", turn.id),
                message,
            ))
        })
        .collect()
}

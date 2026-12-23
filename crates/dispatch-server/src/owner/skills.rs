//! Secret-free, read-only discovery of installed chat skills (`SKILL.md` frontmatter)
//! and built-in chat slash commands for `GET /api/v1/chat/skills`.

use std::collections::HashMap;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use super::types::{
    ChatSkillSource, ChatSkillSummary, ChatSkillsCatalogResponse, ChatSlashCommandSummary,
};

const MAX_SKILL_FILE_BYTES: u64 = 32 * 1024;
const MAX_DISCOVERED_SKILLS: usize = 100;
const MAX_DESCRIPTION_CHARS: usize = 240;

/// Returns the built-in slash commands and read-only discovered `SKILL.md` metadata.
///
/// Never returns raw filesystem paths or file contents. Skips symlinks escaping their
/// configured root directory and bounds file sizes and entry counts.
pub fn discover_chat_skills_catalog() -> ChatSkillsCatalogResponse {
    let env_dirs = std::env::var("DISPATCH_SKILLS_DIRS").ok();
    let cwd = std::env::current_dir().ok();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    discover_chat_skills_catalog_from(env_dirs.as_deref(), cwd.as_deref(), home.as_deref())
}

/// Deterministic helper used by both production discovery and unit tests.
pub fn discover_chat_skills_catalog_from(
    configured_dirs_env: Option<&str>,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> ChatSkillsCatalogResponse {
    let commands = vec![
        ChatSlashCommandSummary {
            name: "compact".to_string(),
            description: "Compact conversation context to free up context window".to_string(),
        },
        ChatSlashCommandSummary {
            name: "skills".to_string(),
            description: "Browse available skills for this chat".to_string(),
        },
    ];

    let mut search_roots: Vec<(PathBuf, ChatSkillSource)> = Vec::new();
    if let Some(raw_env) = configured_dirs_env {
        for entry in raw_env.split(':') {
            let trimmed = entry.trim();
            if !trimmed.is_empty() {
                search_roots.push((PathBuf::from(trimmed), ChatSkillSource::Configured));
            }
        }
    }
    if let Some(ws) = workspace_root {
        for rel in [".agents/skills", ".codex/skills", ".cursor/skills"] {
            search_roots.push((ws.join(rel), ChatSkillSource::Workspace));
        }
    }
    if let Some(home) = home_dir {
        for rel in [
            ".agents/skills",
            ".codex/skills",
            ".gemini/config/skills",
            ".cursor/skills",
        ] {
            search_roots.push((home.join(rel), ChatSkillSource::User));
        }
    }

    let mut by_key: HashMap<String, ChatSkillSummary> = HashMap::new();
    for (root, source) in search_roots {
        if by_key.len() >= MAX_DISCOVERED_SKILLS {
            break;
        }
        scan_skills_root(&root, source, &mut by_key);
    }

    let mut skills: Vec<ChatSkillSummary> = by_key.into_values().collect();
    skills.sort_by_key(|a| a.name.to_lowercase());

    ChatSkillsCatalogResponse { commands, skills }
}

fn scan_skills_root(
    root: &Path,
    source: ChatSkillSource,
    out: &mut HashMap<String, ChatSkillSummary>,
) {
    let Ok(canonical_root) = fs::canonicalize(root) else {
        return;
    };
    if !canonical_root.is_dir() {
        return;
    }
    let Ok(entries) = fs::read_dir(&canonical_root) else {
        return;
    };

    for entry in entries.flatten() {
        if out.len() >= MAX_DISCOVERED_SKILLS {
            break;
        }
        let path = entry.path();
        let Ok(canonical_entry) = fs::canonicalize(&path) else {
            continue;
        };
        // Reject symlinks escaping outside the canonical root directory.
        if !canonical_entry.starts_with(&canonical_root) || !canonical_entry.is_dir() {
            continue;
        }

        let skill_md = canonical_entry.join("SKILL.md");
        if let Some(summary) = read_skill_frontmatter(&canonical_root, &skill_md, source) {
            let key = summary.name.to_lowercase();
            out.entry(key).or_insert(summary);
        }
    }
}

fn read_skill_frontmatter(
    canonical_root: &Path,
    skill_md: &Path,
    source: ChatSkillSource,
) -> Option<ChatSkillSummary> {
    let canonical_file = fs::canonicalize(skill_md).ok()?;
    if !canonical_file.starts_with(canonical_root) || !canonical_file.is_file() {
        return None;
    }
    let meta = fs::metadata(&canonical_file).ok()?;
    if meta.len() > MAX_SKILL_FILE_BYTES {
        return None;
    }

    let file = fs::File::open(&canonical_file).ok()?;
    let mut buf = Vec::with_capacity(meta.len().min(MAX_SKILL_FILE_BYTES) as usize);
    file.take(MAX_SKILL_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .ok()?;
    if buf.len() as u64 > MAX_SKILL_FILE_BYTES {
        return None;
    }
    let content = std::str::from_utf8(&buf).ok()?;
    let (raw_name, raw_desc) = parse_yaml_frontmatter(content)?;
    let name = sanitize_skill_name(&raw_name)?;
    let description = sanitize_description(&raw_desc);
    Some(ChatSkillSummary {
        name,
        description,
        source,
    })
}

fn parse_yaml_frontmatter(content: &str) -> Option<(String, String)> {
    let trimmed = content.trim_start_matches('\u{feff}');
    let mut lines = trimmed.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }
    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut closed = false;

    for line in lines {
        let t = line.trim();
        if t == "---" || t == "..." {
            closed = true;
            break;
        }
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if let Some((key, val)) = t.split_once(':') {
            let k = key.trim().to_ascii_lowercase();
            let v = unquote_yaml_scalar(val.trim());
            match k.as_str() {
                "name" if !v.is_empty() => name = Some(v),
                "description" if !v.is_empty() => description = Some(v),
                _ => {}
            }
        }
    }

    if !closed {
        return None;
    }
    Some((name?, description.unwrap_or_default()))
}

fn unquote_yaml_scalar(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        return trimmed[1..trimmed.len() - 1].trim().to_string();
    }
    trimmed.to_string()
}

fn sanitize_skill_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return None;
    }
    let mut chars = trimmed.chars();
    let first = chars.next()?;
    if !first.is_ascii_alphanumeric() {
        return None;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) {
        return None;
    }
    Some(trimmed.to_string())
}

fn sanitize_description(raw: &str) -> String {
    let collapsed: String = raw
        .replace('\0', "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut out = String::new();
    for (idx, ch) in collapsed.chars().enumerate() {
        if idx >= MAX_DESCRIPTION_CHARS {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_valid_skills_skips_escaping_symlinks_and_respects_precedence() {
        let tmp = tempfile::tempdir().unwrap();
        let configured_dir = tmp.path().join("configured");
        let workspace_dir = tmp.path().join("ws");
        let ws_skills = workspace_dir.join(".agents/skills");
        let outside = tmp.path().join("outside");

        fs::create_dir_all(configured_dir.join("deploy-check")).unwrap();
        fs::create_dir_all(ws_skills.join("deploy-check")).unwrap();
        fs::create_dir_all(ws_skills.join("code-review")).unwrap();
        fs::create_dir_all(&outside).unwrap();

        fs::write(
            configured_dir.join("deploy-check/SKILL.md"),
            "---\nname: deploy-check\ndescription: \"Configured deploy check\"\n---\n# Secret body never exposed\n",
        )
        .unwrap();
        fs::write(
            ws_skills.join("deploy-check/SKILL.md"),
            "---\nname: deploy-check\ndescription: Workspace override ignored\n---\n",
        )
        .unwrap();
        fs::write(
            ws_skills.join("code-review/SKILL.md"),
            "---\nname: code-review\ndescription: Review diffs cleanly\n---\n",
        )
        .unwrap();
        fs::write(
            outside.join("SKILL.md"),
            "---\nname: escaped-secret\ndescription: Must not load\n---\n",
        )
        .unwrap();

        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, ws_skills.join("escaped")).unwrap();

        let catalog = discover_chat_skills_catalog_from(
            Some(configured_dir.to_str().unwrap()),
            Some(&workspace_dir),
            None,
        );

        assert_eq!(catalog.commands.len(), 2);
        assert_eq!(catalog.commands[0].name, "compact");
        assert_eq!(catalog.commands[1].name, "skills");

        assert_eq!(catalog.skills.len(), 2);
        assert_eq!(catalog.skills[0].name, "code-review");
        assert_eq!(catalog.skills[0].source, ChatSkillSource::Workspace);
        assert_eq!(catalog.skills[1].name, "deploy-check");
        assert_eq!(catalog.skills[1].source, ChatSkillSource::Configured);
        assert_eq!(catalog.skills[1].description, "Configured deploy check");
    }
}

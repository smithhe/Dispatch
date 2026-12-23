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
    discover_chat_skills_catalog_for_workspace(None)
}

/// Returns the built-in slash commands with an empty `skills` list (used when a session's
/// assigned remote host is offline or unavailable so local host skills never leak).
pub fn builtin_chat_skills_catalog() -> ChatSkillsCatalogResponse {
    ChatSkillsCatalogResponse {
        commands: vec![
            ChatSlashCommandSummary {
                name: "compact".to_string(),
                description: "Compact conversation context to free up context window".to_string(),
            },
            ChatSlashCommandSummary {
                name: "skills".to_string(),
                description: "Browse available skills for this chat".to_string(),
            },
        ],
        skills: Vec::new(),
    }
}

/// Returns the built-in slash commands and read-only discovered `SKILL.md` metadata,
/// prioritizing skills inside an active session's isolated `worktree_path` when provided
/// and optionally scoping user-level skill lookup to an isolated agent home directory.
pub fn discover_chat_skills_catalog_for_agent_workspace(
    session_worktree: Option<&Path>,
    isolated_home: Option<&Path>,
) -> ChatSkillsCatalogResponse {
    let env_dirs = std::env::var("DISPATCH_SKILLS_DIRS").ok();
    let cwd = std::env::current_dir().ok();
    let home = isolated_home
        .map(Path::to_path_buf)
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from));
    discover_chat_skills_catalog_from_scoped(
        session_worktree,
        env_dirs.as_deref(),
        cwd.as_deref(),
        home.as_deref(),
    )
}

/// Returns the built-in slash commands and read-only discovered `SKILL.md` metadata,
/// prioritizing skills inside an active session's isolated `worktree_path` when provided.
pub fn discover_chat_skills_catalog_for_workspace(
    session_worktree: Option<&Path>,
) -> ChatSkillsCatalogResponse {
    discover_chat_skills_catalog_for_agent_workspace(session_worktree, None)
}

/// Deterministic helper used by both production discovery and unit tests.
pub fn discover_chat_skills_catalog_from(
    configured_dirs_env: Option<&str>,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> ChatSkillsCatalogResponse {
    discover_chat_skills_catalog_from_scoped(None, configured_dirs_env, workspace_root, home_dir)
}

/// Deterministic helper supporting an optional session worktree root ahead of fallback roots.
pub fn discover_chat_skills_catalog_from_scoped(
    session_worktree: Option<&Path>,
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

    let mut search_roots: Vec<(PathBuf, Option<PathBuf>, ChatSkillSource)> = Vec::new();
    if let Some(wt) = session_worktree
        && let Ok(canonical_wt) = fs::canonicalize(wt)
        && canonical_wt.is_dir()
    {
        for rel in [
            ".agents/skills",
            ".claude/skills",
            ".codex/skills",
            ".cursor/skills",
            ".gemini/config/skills",
        ] {
            search_roots.push((
                canonical_wt.join(rel),
                Some(canonical_wt.clone()),
                ChatSkillSource::Workspace,
            ));
        }
    }
    if let Some(raw_env) = configured_dirs_env {
        for entry in raw_env.split(':') {
            let trimmed = entry.trim();
            if !trimmed.is_empty() {
                search_roots.push((PathBuf::from(trimmed), None, ChatSkillSource::Configured));
            }
        }
    }
    if let Some(ws) = workspace_root {
        for rel in [
            ".agents/skills",
            ".claude/skills",
            ".codex/skills",
            ".cursor/skills",
        ] {
            search_roots.push((ws.join(rel), None, ChatSkillSource::Workspace));
        }
    }
    if let Some(home) = home_dir {
        for rel in [
            ".agents/skills",
            ".claude/skills",
            ".codex/skills",
            ".gemini/config/skills",
            ".cursor/skills",
        ] {
            search_roots.push((home.join(rel), None, ChatSkillSource::User));
        }
    }

    let mut by_key: HashMap<String, ChatSkillSummary> = HashMap::new();
    for (root, confinement_parent, source) in search_roots {
        if by_key.len() >= MAX_DISCOVERED_SKILLS {
            break;
        }
        scan_skills_root(&root, confinement_parent.as_deref(), source, &mut by_key);
    }

    let mut skills: Vec<ChatSkillSummary> = by_key.into_values().collect();
    skills.sort_by_key(|a| a.name.to_lowercase());

    ChatSkillsCatalogResponse { commands, skills }
}

fn scan_skills_root(
    root: &Path,
    confinement_parent: Option<&Path>,
    source: ChatSkillSource,
    out: &mut HashMap<String, ChatSkillSummary>,
) {
    let Ok(canonical_root) = fs::canonicalize(root) else {
        return;
    };
    if !canonical_root.is_dir() {
        return;
    }
    // When scanning inside an isolated session worktree, reject symlinks that escape the worktree.
    if let Some(parent) = confinement_parent
        && !canonical_root.starts_with(parent)
    {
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
        if let Some(parent) = confinement_parent
            && !canonical_entry.starts_with(parent)
        {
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
    let mut lines = trimmed.lines().peekable();
    if lines.next()?.trim() != "---" {
        return None;
    }
    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut closed = false;

    while let Some(line) = lines.next() {
        let t = line.trim();
        if !line.starts_with([' ', '\t']) && (t == "---" || t == "...") {
            closed = true;
            break;
        }
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        // Only parse top-level YAML keys; ignore indented nested keys (e.g., `metadata:\n  name:`).
        if line.starts_with([' ', '\t']) {
            continue;
        }
        if let Some((key, raw_val)) = line.split_once(':') {
            let k = key.trim().to_ascii_lowercase();
            let val_trimmed = raw_val.trim();
            let resolved_val = if is_yaml_block_scalar_indicator(val_trimmed) {
                let mut block_lines: Vec<String> = Vec::new();
                while let Some(&next_line) = lines.peek() {
                    let next_trimmed = next_line.trim();
                    if !next_line.starts_with([' ', '\t']) && !next_trimmed.is_empty() {
                        break;
                    }
                    let consumed = lines.next().unwrap_or_default();
                    let trimmed_block = consumed.trim();
                    if !trimmed_block.is_empty() {
                        block_lines.push(trimmed_block.to_string());
                    }
                }
                block_lines.join(" ")
            } else {
                unquote_yaml_scalar(val_trimmed)
            };
            match k.as_str() {
                "name" if !resolved_val.is_empty() => name = Some(resolved_val),
                "description" if !resolved_val.is_empty() => description = Some(resolved_val),
                _ => {}
            }
        }
    }

    if !closed {
        return None;
    }
    Some((name?, description.unwrap_or_default()))
}

fn is_yaml_block_scalar_indicator(raw: &str) -> bool {
    matches!(raw, "|" | ">" | "|-" | ">-" | "|+" | ">+")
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

    #[test]
    fn frontmatter_ignores_indented_nested_keys_and_folds_yaml_block_scalars() {
        let folded = "---\nname: release-audit\nmetadata:\n  name: nested-should-be-ignored\n  description: nested-desc-ignored\ndescription: >-\n  Inspect release artifacts\n  and verify rollback safety.\n---\nBody\n";
        let (name, desc) = parse_yaml_frontmatter(folded).expect("valid folded frontmatter");
        assert_eq!(name, "release-audit");
        assert_eq!(
            desc,
            "Inspect release artifacts and verify rollback safety."
        );

        let literal = "---\nname: lint-pass\ndescription: |\n  Run workspace format\n  and clippy checks.\n---\n";
        let (name2, desc2) = parse_yaml_frontmatter(literal).expect("valid literal frontmatter");
        assert_eq!(name2, "lint-pass");
        assert_eq!(desc2, "Run workspace format and clippy checks.");
    }

    #[test]
    fn session_worktree_skills_take_precedence_and_enforce_worktree_confinement() {
        let tmp = tempfile::tempdir().unwrap();
        let worktree = tmp.path().join("wt");
        let wt_skills = worktree.join(".gemini/config/skills/wt-skill");
        let fallback_ws = tmp.path().join("ws");
        let fallback_skills = fallback_ws.join(".agents/skills/wt-skill");
        let outside = tmp.path().join("outside_escape");

        fs::create_dir_all(&wt_skills).unwrap();
        fs::create_dir_all(&fallback_skills).unwrap();
        fs::create_dir_all(&outside).unwrap();

        fs::write(
            wt_skills.join("SKILL.md"),
            "---\nname: wt-skill\ndescription: Worktree version wins\n---\n",
        )
        .unwrap();
        fs::write(
            fallback_skills.join("SKILL.md"),
            "---\nname: wt-skill\ndescription: Fallback version loses\n---\n",
        )
        .unwrap();
        fs::write(
            outside.join("SKILL.md"),
            "---\nname: escape-skill\ndescription: Escaped worktree\n---\n",
        )
        .unwrap();

        #[cfg(unix)]
        {
            fs::create_dir_all(worktree.join(".agents")).unwrap();
            std::os::unix::fs::symlink(&outside, worktree.join(".agents/skills")).unwrap();
        }

        let catalog = discover_chat_skills_catalog_from_scoped(
            Some(&worktree),
            None,
            Some(&fallback_ws),
            None,
        );
        assert_eq!(catalog.skills.len(), 1);
        assert_eq!(catalog.skills[0].name, "wt-skill");
        assert_eq!(catalog.skills[0].description, "Worktree version wins");
        assert_eq!(catalog.skills[0].source, ChatSkillSource::Workspace);

        // `.claude/skills` is also discovered cleanly in workspace/home roots.
        let claude_skill = worktree.join(".claude/skills/claude-audit");
        fs::create_dir_all(&claude_skill).unwrap();
        fs::write(
            claude_skill.join("SKILL.md"),
            "---\nname: claude-audit\ndescription: Claude skill folder discovery\n---\n",
        )
        .unwrap();
        let catalog2 = discover_chat_skills_catalog_from_scoped(
            Some(&worktree),
            None,
            Some(&fallback_ws),
            None,
        );
        assert!(catalog2.skills.iter().any(|s| s.name == "claude-audit"));
    }
}

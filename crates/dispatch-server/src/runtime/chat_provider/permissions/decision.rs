//! Policy kernel adapters (`dispatch_kernels::runtime::acp_policy`), approval action
//! classification, ACP permission option extraction and response building, Codex autonomy
//! mapping, correlation read-only bridge, and redacted permission log fields.

use dispatch_core::{ActionType, ChatAutonomyMode, RuntimeKind};
use dispatch_kernels::domain::policy_scope as kernel_policy;
use dispatch_kernels::runtime::acp_policy::{
    self as kernel_acp, AcpAvailableSessionModes, AcpSessionMode, AcpToolKindClass, AutonomyMode,
    OsSandboxMode, PermissionGrantPolicy, PermissionOptionAvailability, PermissionOptionSelection,
};
use serde_json::{Value, json};

use super::super::super::os_sandbox::AcpOsSandboxMode;
use super::super::normalization::sanitize_provider_text;
use super::cursor_correlation::CursorPermissionCorrelation;
use super::facts::{
    collect_non_empty_strings, collect_object_values, contains_whitespace_padded_key,
    extract_changes_value_with_move, extract_command_value, extract_direct_change_fields,
    map_indicates_move, normalize_acp_raw_input_objects, trim_json_keys_merging_collisions,
};
use super::paths::{collect_acp_target_paths_and_cwds, collect_codex_target_paths_and_cwds};
use super::read_only::is_safe_read_only_acp_permission_request_with_git_policy;

pub(in super::super) const fn action_type_to_kernel(
    action: ActionType,
) -> kernel_policy::ActionType {
    match action {
        ActionType::ReadRepo => kernel_policy::ActionType::ReadRepo,
        ActionType::CreateBranch => kernel_policy::ActionType::CreateBranch,
        ActionType::PushCode => kernel_policy::ActionType::PushCode,
        ActionType::OpenPullRequest => kernel_policy::ActionType::OpenPullRequest,
        ActionType::CommentPullRequest => kernel_policy::ActionType::CommentPullRequest,
        ActionType::MergePullRequest => kernel_policy::ActionType::MergePullRequest,
        ActionType::RunTests => kernel_policy::ActionType::RunTests,
        ActionType::DeployStaging => kernel_policy::ActionType::DeployStaging,
        ActionType::DeployProduction => kernel_policy::ActionType::DeployProduction,
        ActionType::ModifyInfrastructure => kernel_policy::ActionType::ModifyInfrastructure,
        ActionType::ManageTickets => kernel_policy::ActionType::ManageTickets,
    }
}

pub(in super::super) const fn autonomy_to_kernel(mode: ChatAutonomyMode) -> AutonomyMode {
    match mode {
        ChatAutonomyMode::PlanReadOnly => AutonomyMode::PlanReadOnly,
        ChatAutonomyMode::ApprovalRequired => AutonomyMode::ApprovalRequired,
        ChatAutonomyMode::AutoEdit => AutonomyMode::AutoEdit,
        ChatAutonomyMode::AutoApprove => AutonomyMode::AutoApprove,
        ChatAutonomyMode::FullAccess => AutonomyMode::FullAccess,
    }
}

pub(in super::super) const fn os_sandbox_from_kernel(mode: OsSandboxMode) -> AcpOsSandboxMode {
    match mode {
        OsSandboxMode::Disabled => AcpOsSandboxMode::Disabled,
        OsSandboxMode::WorkspaceWrite => AcpOsSandboxMode::WorkspaceWrite,
    }
}

pub(in super::super) fn classify_acp_tool_kind_class(method_or_kind: &str) -> AcpToolKindClass {
    let lower = method_or_kind.trim().to_ascii_lowercase();
    if matches!(lower.as_str(), "read" | "search") {
        return AcpToolKindClass::ReadOrSearch;
    }
    if lower.contains("filechange")
        || matches!(
            lower.as_str(),
            "edit" | "write" | "patch" | "delete" | "move"
        )
    {
        return AcpToolKindClass::LocalFileEdit;
    }
    AcpToolKindClass::CommandOrOther
}

/// Returns `true` when an [`ActionType`] is high-impact or targets a deployment/infrastructure
/// environment and therefore MUST always require owner approval even under `AutoEdit`.
pub(in super::super) const fn is_privileged_or_deploy_action(action: ActionType) -> bool {
    kernel_acp::is_privileged_or_deploy_action(action_type_to_kernel(action))
}

/// Returns `true` when `word` appears in lowercase `haystack_lower` bounded on both sides by
/// non-ASCII-alphanumeric/non-underscore characters (or start/end of string).
fn contains_ascii_word(haystack_lower: &str, word: &str) -> bool {
    if word.is_empty() {
        return false;
    }
    let bytes = haystack_lower.as_bytes();
    let word_len = word.len();
    let mut start = 0;
    while let Some(rel) = haystack_lower[start..].find(word) {
        let idx = start + rel;
        let before_ok =
            idx == 0 || !(bytes[idx - 1].is_ascii_alphanumeric() || bytes[idx - 1] == b'_');
        let after = idx + word_len;
        let after_ok =
            after == bytes.len() || !(bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_');
        if before_ok && after_ok {
            return true;
        }
        start = idx + 1;
    }
    false
}

/// Classifies a provider approval request (from method name, tool kind, and summary/command text)
/// into a canonical [`ActionType`] while failing safe on privileged/deploy/infrastructure keywords.
fn classify_approval_action(method_or_kind: &str, summary: &str) -> ActionType {
    let combined = format!("{method_or_kind} {summary}").to_ascii_lowercase();
    if combined.contains("terraform")
        || contains_ascii_word(&combined, "tofu")
        || combined.contains("opentofu")
        || combined.contains("pulumi")
        || combined.contains("ansible")
        || combined.contains("cloudformation")
        || combined.contains("kubectl")
        || contains_ascii_word(&combined, "helm")
        || combined.contains("modify_infrastructure")
        || combined.contains("modify infrastructure")
        || combined.contains("infrastructure")
    {
        return ActionType::ModifyInfrastructure;
    }
    if combined.contains("deploy") && (combined.contains("prod") || combined.contains("production"))
    {
        return ActionType::DeployProduction;
    }
    if combined.contains("deploy") {
        return ActionType::DeployStaging;
    }
    if combined.contains("pr merge")
        || combined.contains("merge_pull_request")
        || combined.contains("merge pull request")
        || combined.contains("merge pr")
    {
        return ActionType::MergePullRequest;
    }
    let lower_kind = method_or_kind.to_ascii_lowercase();
    if lower_kind.contains("filechange")
        || lower_kind.contains("patch")
        || lower_kind.contains("edit")
        || lower_kind.contains("write")
        || lower_kind.contains("delete")
        || lower_kind.contains("move")
        || combined.contains("git push")
        || combined.contains("push_code")
    {
        return ActionType::PushCode;
    }
    if lower_kind == "read" || lower_kind == "search" {
        return ActionType::ReadRepo;
    }
    ActionType::RunTests
}

/// Returns `true` when an operation may be auto-approved under [`ChatAutonomyMode::AutoEdit`].
///
/// Strictly permits ONLY local workspace read/search/file-edit operations (and never privileged,
/// deploy, or infrastructure actions). Arbitrary shell/command execution (`commandExecution`,
/// `execute`, `terminal`, or unknown kinds) ALWAYS routes to human approval.
pub(in super::super) fn should_auto_approve_in_auto_edit(
    method_or_kind: &str,
    action: ActionType,
    has_working_dir: bool,
) -> bool {
    kernel_acp::should_auto_approve_tool_in_auto_edit(
        classify_acp_tool_kind_class(method_or_kind),
        action_type_to_kernel(action),
        has_working_dir,
    )
}

/// Classifies a Codex server-to-client approval RPC by inspecting all relevant fields (`reason`,
/// `command` as string or array, `parsedCmd`, `changes`, top-level direct path/`files`/`paths`,
/// `summary`, `cwd`, and `grantRoot`) so `reason` can never shadow a privileged `command` or path
/// and the Decision Inbox card surfaces the full action.
pub(in super::super) fn classify_codex_approval_request(
    method: &str,
    params: &Value,
    secrets: &[&str],
) -> (ActionType, String) {
    let trimmed_owned =
        contains_whitespace_padded_key(params).then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_owned.as_ref().unwrap_or(params);
    let mut reasons = Vec::new();
    collect_non_empty_strings(params_view.get("reason"), &mut reasons);
    let mut unique_commands: Vec<String> = Vec::new();
    for key in ["command", "cmd", "parsedCmd"] {
        if let Some(c) = params_view.get(key).and_then(extract_command_value)
            && !unique_commands.contains(&c)
        {
            unique_commands.push(c);
        }
    }
    let top_move_ctx = params_view
        .as_object()
        .is_some_and(|m| map_indicates_move(m, false));
    let changes = params_view
        .get("changes")
        .and_then(|v| extract_changes_value_with_move(v, top_move_ctx));
    let mut top_level_paths = params_view
        .as_object()
        .map(|m| extract_direct_change_fields(m, false, top_move_ctx))
        .unwrap_or_default();
    for batch_field in ["files", "paths"] {
        if let Some(batch_val) = params_view.get(batch_field)
            && !batch_val.is_null()
            && let Some(extracted) = extract_changes_value_with_move(batch_val, top_move_ctx)
        {
            top_level_paths.push(extracted);
        }
    }
    let top_level_paths_str = (!top_level_paths.is_empty()).then(|| top_level_paths.join(", "));
    let mut summary_fields = Vec::new();
    collect_non_empty_strings(params_view.get("summary"), &mut summary_fields);
    let mut top_cwds = Vec::new();
    collect_non_empty_strings(params_view.get("cwd"), &mut top_cwds);
    let mut grant_roots = Vec::new();
    collect_non_empty_strings(params_view.get("grantRoot"), &mut grant_roots);
    let mut kind_strings = Vec::new();
    collect_non_empty_strings(params_view.get("kind"), &mut kind_strings);

    let mut collected_paths = Vec::new();
    let mut collected_cwds = Vec::new();
    let _ = collect_codex_target_paths_and_cwds(params, &mut collected_paths, &mut collected_cwds);
    let mut unique_collected_paths = Vec::new();
    for p in collected_paths {
        if !unique_collected_paths.contains(&p) {
            unique_collected_paths.push(p);
        }
    }
    let mut unique_collected_cwds = Vec::new();
    for c in collected_cwds {
        if !unique_collected_cwds.contains(&c) {
            unique_collected_cwds.push(c);
        }
    }
    let collected_paths_joined =
        (!unique_collected_paths.is_empty()).then(|| unique_collected_paths.join(" "));
    let collected_cwds_joined =
        (!unique_collected_cwds.is_empty()).then(|| unique_collected_cwds.join(" "));

    let mut classify_parts: Vec<&str> = Vec::new();
    for r in &reasons {
        classify_parts.push(r.as_str());
    }
    for k in &kind_strings {
        classify_parts.push(k.as_str());
    }
    for c in &unique_commands {
        classify_parts.push(c.as_str());
    }
    if let Some(ref ch) = changes {
        classify_parts.push(ch.as_str());
    }
    if let Some(ref tp) = top_level_paths_str {
        classify_parts.push(tp.as_str());
    }
    if let Some(ref cp) = collected_paths_joined {
        classify_parts.push(cp.as_str());
    }
    for s in &summary_fields {
        classify_parts.push(s.as_str());
    }
    for d in &top_cwds {
        classify_parts.push(d.as_str());
    }
    if let Some(ref cc) = collected_cwds_joined {
        classify_parts.push(cc.as_str());
    }
    for g in &grant_roots {
        classify_parts.push(g.as_str());
    }

    let classify_text = classify_parts.join(" ");
    let action = classify_approval_action(method, &classify_text);

    let mut summary_parts: Vec<String> = Vec::new();
    for r in &reasons {
        summary_parts.push(r.clone());
    }
    for c in &unique_commands {
        summary_parts.push(format!("command: `{c}`"));
    }
    if let Some(ref ch) = changes {
        summary_parts.push(format!("changes: {ch}"));
    }
    if let Some(ref tp) = top_level_paths_str {
        summary_parts.push(format!("paths: {tp}"));
    }
    let already_listed_paths: Vec<&str> = changes
        .iter()
        .flat_map(|ch| ch.split(", "))
        .chain(top_level_paths.iter().flat_map(|tp| tp.split(", ")))
        .map(str::trim)
        .collect();
    let uncovered_paths: Vec<&str> = unique_collected_paths
        .iter()
        .map(String::as_str)
        .filter(|p| !already_listed_paths.contains(p))
        .collect();
    if !uncovered_paths.is_empty() {
        summary_parts.push(format!("paths: {}", uncovered_paths.join(", ")));
    }
    for s in &summary_fields {
        if !reasons.contains(s) {
            summary_parts.push(s.clone());
        }
    }
    for d in &top_cwds {
        summary_parts.push(format!("cwd: {d}"));
    }
    let uncovered_cwds: Vec<&str> = unique_collected_cwds
        .iter()
        .map(String::as_str)
        .filter(|c| !top_cwds.iter().any(|d| d == *c))
        .collect();
    if !uncovered_cwds.is_empty() {
        summary_parts.push(format!("cwd: {}", uncovered_cwds.join(", ")));
    }
    for g in &grant_roots {
        summary_parts.push(format!("grantRoot: {g}"));
    }
    let raw_summary = if summary_parts.is_empty() {
        format!("Codex requested approval via `{method}`")
    } else {
        summary_parts.join(" | ")
    };
    (action, sanitize_provider_text(&raw_summary, secrets))
}

pub(in super::super) fn desired_acp_mode_for_autonomy(
    autonomy: ChatAutonomyMode,
    active_mode: Option<&str>,
    available_modes: &[String],
) -> Option<&'static str> {
    let active = active_mode.map(|mode| match mode {
        "plan" => AcpSessionMode::Plan,
        "accept-edits" => AcpSessionMode::AcceptEdits,
        "ask" => AcpSessionMode::Ask,
        "default" => AcpSessionMode::Default,
        "agent" => AcpSessionMode::Agent,
        _ => AcpSessionMode::Other,
    });
    let available = AcpAvailableSessionModes {
        has_plan: available_modes.iter().any(|m| m == "plan"),
        has_default: available_modes.iter().any(|m| m == "default"),
        has_agent: available_modes.iter().any(|m| m == "agent"),
    };
    kernel_acp::resolve_desired_acp_session_mode(autonomy_to_kernel(autonomy), active, available)
        .and_then(AcpSessionMode::as_str)
}

pub(in super::super) struct ExtractedAcpPermissionOptions {
    pub(in super::super) availability: PermissionOptionAvailability,
    allow_once_id: Option<String>,
    allow_always_id: Option<String>,
    reject_once_id: Option<String>,
    reject_always_id: Option<String>,
}

/// Extracts typed option availability and first valid non-empty `optionId` per ACP permission
/// kind (`allow_once`, `allow_always`, `reject_once`, `reject_always`).
pub(in super::super) fn extract_acp_permission_options(
    params: &Value,
) -> ExtractedAcpPermissionOptions {
    let mut allow_once_id: Option<String> = None;
    let mut allow_always_id: Option<String> = None;
    let mut reject_once_id: Option<String> = None;
    let mut reject_always_id: Option<String> = None;

    if let Some(opts) = params.get("options").and_then(Value::as_array) {
        for opt in opts {
            let Some(kind) = opt.get("kind").and_then(Value::as_str) else {
                continue;
            };
            let Some(option_id) = opt
                .get("optionId")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
            else {
                continue;
            };
            match kind {
                "allow_once" if allow_once_id.is_none() => {
                    allow_once_id = Some(option_id.to_string());
                }
                "allow_always" if allow_always_id.is_none() => {
                    allow_always_id = Some(option_id.to_string());
                }
                "reject_once" if reject_once_id.is_none() => {
                    reject_once_id = Some(option_id.to_string());
                }
                "reject_always" if reject_always_id.is_none() => {
                    reject_always_id = Some(option_id.to_string());
                }
                _ => {}
            }
        }
    }

    ExtractedAcpPermissionOptions {
        availability: PermissionOptionAvailability {
            has_allow_once: allow_once_id.is_some(),
            has_allow_always: allow_always_id.is_some(),
            has_reject_once: reject_once_id.is_some(),
            has_reject_always: reject_always_id.is_some(),
        },
        allow_once_id,
        allow_always_id,
        reject_once_id,
        reject_always_id,
    }
}

pub(in super::super) fn build_acp_chat_permission_response_for_selection(
    id: &Value,
    extracted: &ExtractedAcpPermissionOptions,
    selection: PermissionOptionSelection,
) -> Value {
    let selected_id = match selection {
        PermissionOptionSelection::AllowOnce => extracted.allow_once_id.as_deref(),
        PermissionOptionSelection::AllowAlways => extracted.allow_always_id.as_deref(),
        PermissionOptionSelection::RejectOnce => extracted.reject_once_id.as_deref(),
        PermissionOptionSelection::RejectAlways => extracted.reject_always_id.as_deref(),
        PermissionOptionSelection::Cancelled => None,
    };
    let outcome = match selected_id {
        Some(option_id) => json!({
            "outcome": "selected",
            "optionId": option_id,
        }),
        None => json!({ "outcome": "cancelled" }),
    };
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "outcome": outcome },
    })
}

pub(in super::super) fn build_acp_chat_permission_response(
    id: &Value,
    params: &Value,
    allow: bool,
) -> Value {
    let extracted = extract_acp_permission_options(params);
    let grant = if allow {
        PermissionGrantPolicy::AllowOnceOnly
    } else {
        PermissionGrantPolicy::Reject
    };
    let selection = kernel_acp::select_permission_option(extracted.availability, grant);
    build_acp_chat_permission_response_for_selection(id, &extracted, selection)
}

pub(in super::super) fn classify_acp_permission_request(
    params: &Value,
    secrets: &[&str],
) -> (String, ActionType, String) {
    let trimmed_params_owned =
        contains_whitespace_padded_key(params).then(|| trim_json_keys_merging_collisions(params));
    let params_view = trimmed_params_owned.as_ref().unwrap_or(params);
    let mut tool_calls = Vec::new();
    collect_object_values(params_view.get("toolCall"), &mut tool_calls);
    let mut kind_strings = Vec::new();
    let mut titles = Vec::new();
    let mut raw_input_hints = Vec::new();
    let mut normalized_raw_inputs: Vec<Value> = Vec::new();
    let mut collect_input_container = |container: &Value| {
        for input_key in ["rawInput", "input", "args"] {
            if let Some(ri) = container.get(input_key)
                && !ri.is_null()
            {
                let hint = match ri.as_str() {
                    Some(s) => s.to_string(),
                    None => ri.to_string(),
                };
                if !hint.is_empty() && !raw_input_hints.contains(&hint) {
                    raw_input_hints.push(hint);
                }
                let (raw_input_objs, _) = normalize_acp_raw_input_objects(Some(ri));
                for raw in raw_input_objs {
                    if contains_whitespace_padded_key(&raw) {
                        normalized_raw_inputs.push(trim_json_keys_merging_collisions(&raw));
                    } else {
                        normalized_raw_inputs.push(raw);
                    }
                }
            }
        }
    };
    for tc in &tool_calls {
        collect_non_empty_strings(tc.get("kind"), &mut kind_strings);
        collect_non_empty_strings(tc.get("title"), &mut titles);
        collect_input_container(tc);
    }
    collect_input_container(params_view);
    // Rank multiple collided `kind` strings in 3 tiers so `AutoEdit` and classification always
    // observe the most privileged operation:
    //   1. Non-auto-approvable kinds (`execute`, `terminal`, unknown)
    //   2. Mutating local-file kinds (`write`, `edit`, `delete`, `move`, `patch`)
    //   3. Remaining kinds (`read`, `search`)
    let tool_kind = kind_strings
        .iter()
        .find(|k| !should_auto_approve_in_auto_edit(k, ActionType::PushCode, true))
        .or_else(|| {
            kind_strings
                .iter()
                .find(|k| !matches!(k.trim().to_ascii_lowercase().as_str(), "read" | "search"))
        })
        .or_else(|| kind_strings.first())
        .cloned()
        .unwrap_or_default();

    let mut structured_paths = Vec::new();
    let mut structured_cwds = Vec::new();
    let _ = collect_acp_target_paths_and_cwds(
        &tool_kind,
        params,
        &mut structured_paths,
        &mut structured_cwds,
    );
    let mut unique_paths = Vec::new();
    for p in structured_paths {
        if !unique_paths.contains(&p) {
            unique_paths.push(p);
        }
    }
    let mut unique_cwds = Vec::new();
    for c in structured_cwds {
        if !unique_cwds.contains(&c) {
            unique_cwds.push(c);
        }
    }
    let mut reasons = Vec::new();
    collect_non_empty_strings(params_view.get("reason"), &mut reasons);
    let mut summary_fields = Vec::new();
    collect_non_empty_strings(params_view.get("summary"), &mut summary_fields);
    let mut unique_commands: Vec<String> = Vec::new();
    let mut cmd_containers: Vec<&Value> =
        Vec::with_capacity(1 + tool_calls.len() + normalized_raw_inputs.len());
    cmd_containers.push(params_view);
    cmd_containers.extend(tool_calls.iter().copied());
    cmd_containers.extend(normalized_raw_inputs.iter());
    for container in cmd_containers {
        for key in ["command", "cmd", "CommandLine", "parsedCmd", "argv"] {
            if let Some(c) = container.get(key).and_then(extract_command_value)
                && !unique_commands.contains(&c)
            {
                unique_commands.push(c);
            }
        }
    }
    let base_summary = titles
        .first()
        .cloned()
        .or_else(|| reasons.first().cloned())
        .or_else(|| unique_commands.first().cloned())
        .or_else(|| summary_fields.first().cloned())
        .unwrap_or_else(|| "Antigravity ACP requested tool permission".to_string());

    let mut classify_parts: Vec<String> = vec![base_summary.clone()];
    for t in &titles {
        if *t != base_summary {
            classify_parts.push(t.clone());
        }
    }
    for k in &kind_strings {
        if *k != tool_kind {
            classify_parts.push(k.clone());
        }
    }
    for r in &reasons {
        if *r != base_summary {
            classify_parts.push(r.clone());
        }
    }
    for c in &unique_commands {
        if *c != base_summary {
            classify_parts.push(c.clone());
        }
    }
    for s in &summary_fields {
        if *s != base_summary {
            classify_parts.push(s.clone());
        }
    }
    for hint in &raw_input_hints {
        classify_parts.push(hint.clone());
    }
    if !unique_paths.is_empty() {
        classify_parts.push(unique_paths.join(" "));
    }
    if !unique_cwds.is_empty() {
        classify_parts.push(unique_cwds.join(" "));
    }
    let classify_text = classify_parts.join(" ");
    let action = classify_approval_action(&tool_kind, &classify_text);

    let mut summary_parts: Vec<String> = vec![base_summary.clone()];
    if kind_strings.len() > 1 {
        summary_parts.push(format!("kinds: {}", kind_strings.join(", ")));
    }
    for t in &titles {
        if !summary_parts.contains(t) {
            summary_parts.push(t.clone());
        }
    }
    for r in &reasons {
        if !summary_parts.contains(r) {
            summary_parts.push(r.clone());
        }
    }
    for s in &summary_fields {
        if !summary_parts.contains(s) {
            summary_parts.push(s.clone());
        }
    }
    for c in &unique_commands {
        if base_summary != *c {
            summary_parts.push(format!("command: `{c}`"));
        }
    }
    if !unique_paths.is_empty() {
        let joined_paths = unique_paths.join(", ");
        if base_summary != joined_paths {
            let non_exact_paths: Vec<&str> = unique_paths
                .iter()
                .map(String::as_str)
                .filter(|p| base_summary != *p)
                .collect();
            if !non_exact_paths.is_empty() {
                summary_parts.push(format!("paths: {}", non_exact_paths.join(", ")));
            }
        }
    }
    if !unique_cwds.is_empty() {
        summary_parts.push(format!("cwd: {}", unique_cwds.join(", ")));
    }
    let raw_summary = summary_parts.join(" | ");
    let safe_summary = sanitize_provider_text(&raw_summary, secrets);
    (tool_kind, action, safe_summary)
}

pub(in super::super) fn is_safe_read_only_acp_permission_for_correlation(
    cursor_correlation: &CursorPermissionCorrelation,
    params: &Value,
    tool_kind: &str,
    runtime_kind: RuntimeKind,
    resolved_cwd: &str,
    allow_git_read_only: bool,
) -> bool {
    match cursor_correlation {
        CursorPermissionCorrelation::NotApplicable => {
            is_safe_read_only_acp_permission_request_with_git_policy(
                params,
                tool_kind,
                runtime_kind,
                Some(resolved_cwd),
                allow_git_read_only,
            )
        }
        CursorPermissionCorrelation::MissingOrRejected { .. } => false,
        CursorPermissionCorrelation::Correlated {
            read_only_params: Some(effective_params),
            ..
        } => is_safe_read_only_acp_permission_request_with_git_policy(
            effective_params,
            tool_kind,
            runtime_kind,
            Some(resolved_cwd),
            allow_git_read_only,
        ),
        CursorPermissionCorrelation::Correlated {
            read_only_params: None,
            ..
        } => false,
    }
}

pub(in super::super) fn redacted_acp_permission_log_fields<'a>(
    params: &'a Value,
    secret_refs: &[&str],
) -> (Vec<&'a str>, String, String) {
    let tool_call = params.get("toolCall").and_then(Value::as_object);
    let mut tool_call_keys: Vec<&'a str> = tool_call
        .map(|obj| obj.keys().map(String::as_str).collect())
        .unwrap_or_default();
    tool_call_keys.sort_unstable();
    let raw_tool_name = tool_call
        .and_then(|tc| {
            ["toolName", "name", "tool"]
                .into_iter()
                .filter_map(|k| tc.get(k).and_then(Value::as_str))
                .map(str::trim)
                .find(|s| !s.is_empty())
        })
        .unwrap_or("");
    let safe_tool_name: String = sanitize_provider_text(raw_tool_name, secret_refs)
        .chars()
        .take(80)
        .collect();
    let raw_title = tool_call
        .and_then(|tc| tc.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let safe_title: String = sanitize_provider_text(raw_title, secret_refs)
        .chars()
        .take(120)
        .collect();
    (tool_call_keys, safe_tool_name, safe_title)
}

pub(in super::super) fn codex_autonomy_params(
    mode: ChatAutonomyMode,
    has_worktree: bool,
) -> (&'static str, &'static str) {
    match mode {
        ChatAutonomyMode::PlanReadOnly => ("read-only", "untrusted"),
        ChatAutonomyMode::ApprovalRequired => {
            if has_worktree {
                ("workspace-write", "on-request")
            } else {
                ("read-only", "on-request")
            }
        }
        ChatAutonomyMode::AutoEdit => {
            if has_worktree {
                ("workspace-write", "on-request")
            } else {
                ("read-only", "on-request")
            }
        }
        ChatAutonomyMode::AutoApprove => {
            // Match Codex's own OS-enforced `--full-auto` sandbox when a workspace/worktree is
            // bound: workspace reads, edits, and commands execute without prompting while the
            // OS `workspace-write` sandbox denies escapes. Unbound sessions downgrade to
            // `read-only` + `on-request`.
            if has_worktree {
                ("workspace-write", "never")
            } else {
                ("read-only", "on-request")
            }
        }
        // Unrestricted Full Access: Codex executes with `danger-full-access` and `never`
        // (no interactive approval RPCs).
        ChatAutonomyMode::FullAccess => ("danger-full-access", "never"),
    }
}

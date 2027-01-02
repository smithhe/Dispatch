//! GraphQL subscription root-field extraction for targeted in-session resubscribe catch-up.

use std::collections::HashSet;

use crate::linear_subscriptions::ResourceKind;

use super::events::classify_resource_name;
use super::types::SubscriptionOperation;

pub(super) fn inferred_resubscribe_resources(
    op: Option<&SubscriptionOperation>,
    observed_resources: Option<&HashSet<ResourceKind>>,
    tracked_resources: &[ResourceKind],
) -> Vec<ResourceKind> {
    let Some(op) = op else {
        return Vec::new();
    };
    let Some(root_field) = extract_single_root_selection_field(
        &op.payload.query,
        op.payload.operation_name.as_deref(),
    ) else {
        // Multi-root, top-level fragment, ambiguous multi-operation document, or unparseable
        // query: fall back conservatively to all tracked resources.
        return tracked_resources.to_vec();
    };
    let static_kind = classify_resource_name(root_field);
    if static_kind == ResourceKind::Unknown {
        return tracked_resources.to_vec();
    }
    tracked_resources
        .iter()
        .copied()
        .filter(|&kind| {
            kind == static_kind
                || observed_resources.is_some_and(|observed| observed.contains(&kind))
        })
        .collect()
}

/// Extracts the single top-level root field name from the target GraphQL subscription operation,
/// scanning all top-level definitions (skipping `fragment`, `query`, and `mutation` blocks),
/// disambiguating multi-operation documents via `operation_name`, and skipping comments, strings,
/// variable/argument parentheses, directives, aliases, and nested selection sets. Returns `None`
/// whenever the target operation or its single root field cannot be uniquely identified.
pub(super) fn extract_single_root_selection_field<'a>(
    query: &'a str,
    operation_name: Option<&str>,
) -> Option<&'a str> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut i = 0_usize;

    let skip_ws_and_comments = |idx: &mut usize| {
        while *idx < len {
            if bytes[*idx].is_ascii_whitespace() || bytes[*idx] == b',' {
                *idx += 1;
            } else if bytes[*idx] == b'#' {
                while *idx < len && bytes[*idx] != b'\n' {
                    *idx += 1;
                }
            } else {
                break;
            }
        }
    };

    let skip_string = |idx: &mut usize| -> bool {
        if *idx + 2 < len && &bytes[*idx..*idx + 3] == b"\"\"\"" {
            *idx += 3;
            while *idx + 2 < len {
                if *idx + 3 < len && &bytes[*idx..*idx + 4] == b"\\\"\"\"" {
                    *idx += 4;
                    continue;
                }
                if &bytes[*idx..*idx + 3] == b"\"\"\"" {
                    *idx += 3;
                    return true;
                }
                *idx += 1;
            }
            *idx = len;
            false
        } else {
            *idx += 1;
            while *idx < len {
                if bytes[*idx] == b'\\' {
                    *idx = (*idx + 2).min(len);
                    continue;
                }
                if bytes[*idx] == b'"' {
                    *idx += 1;
                    return true;
                }
                *idx += 1;
            }
            false
        }
    };

    let skip_parens = |idx: &mut usize| -> bool {
        let mut paren_depth = 1_usize;
        *idx += 1;
        while *idx < len && paren_depth > 0 {
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'#' => {
                    while *idx < len && bytes[*idx] != b'\n' {
                        *idx += 1;
                    }
                }
                b'(' => {
                    paren_depth += 1;
                    *idx += 1;
                }
                b')' => {
                    paren_depth -= 1;
                    *idx += 1;
                }
                _ => *idx += 1,
            }
        }
        paren_depth == 0
    };

    let scan_ident = |idx: &mut usize| -> Option<&'a str> {
        if *idx >= len || !(bytes[*idx].is_ascii_alphabetic() || bytes[*idx] == b'_') {
            return None;
        }
        let start = *idx;
        *idx += 1;
        while *idx < len && (bytes[*idx].is_ascii_alphanumeric() || bytes[*idx] == b'_') {
            *idx += 1;
        }
        Some(&query[start..*idx])
    };

    // Skips a balanced `{ ... }` block starting at `bytes[*idx] == b'{'`.
    let skip_selection_set = |idx: &mut usize| -> bool {
        if *idx >= len || bytes[*idx] != b'{' {
            return false;
        }
        let mut depth = 1_usize;
        *idx += 1;
        while *idx < len && depth > 0 {
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'#' => {
                    while *idx < len && bytes[*idx] != b'\n' {
                        *idx += 1;
                    }
                }
                b'{' => {
                    depth += 1;
                    *idx += 1;
                }
                b'}' => {
                    depth -= 1;
                    *idx += 1;
                }
                _ => *idx += 1,
            }
        }
        depth == 0
    };

    // Parses a balanced `{ ... }` selection set starting at `bytes[*idx] == b'{'`, advancing
    // past the closing `}` and returning `Ok(Some(field))` if exactly one concrete top-level
    // root field is selected, `Ok(None)` if zero/multiple/fragment selections appear at depth 1,
    // or `Err(())` if the block is syntactically unclosed/malformed.
    let parse_selection_set = |idx: &mut usize| -> Result<Option<&'a str>, ()> {
        if *idx >= len || bytes[*idx] != b'{' {
            return Err(());
        }
        *idx += 1;
        let mut depth = 1_usize;
        let mut root_field: Option<&'a str> = None;
        let mut ambiguous = false;
        while *idx < len && depth > 0 {
            skip_ws_and_comments(idx);
            if *idx >= len {
                return Err(());
            }
            match bytes[*idx] {
                b'"' => {
                    if !skip_string(idx) {
                        return Err(());
                    }
                }
                b'(' => {
                    if !skip_parens(idx) {
                        return Err(());
                    }
                }
                b'{' => {
                    depth += 1;
                    *idx += 1;
                }
                b'}' => {
                    depth -= 1;
                    *idx += 1;
                }
                b'@' => {
                    *idx += 1;
                    let _ = scan_ident(idx);
                    skip_ws_and_comments(idx);
                    if *idx < len && bytes[*idx] == b'(' && !skip_parens(idx) {
                        return Err(());
                    }
                }
                b'.' if depth == 1 => {
                    ambiguous = true;
                    *idx += 1;
                }
                _ if depth == 1 => {
                    let Some(mut field_name) = scan_ident(idx) else {
                        return Err(());
                    };
                    skip_ws_and_comments(idx);
                    if *idx < len && bytes[*idx] == b':' {
                        *idx += 1;
                        skip_ws_and_comments(idx);
                        field_name = scan_ident(idx).ok_or(())?;
                    }
                    if root_field.is_some() {
                        ambiguous = true;
                    } else {
                        root_field = Some(field_name);
                    }
                }
                _ => *idx += 1,
            }
        }
        if depth != 0 {
            return Err(());
        }
        Ok(if ambiguous { None } else { root_field })
    };

    // Skips optional variable definitions `(...)`, directives `@dir(...)`, or fragment type
    // conditions until reaching the opening `{` of the definition's selection set.
    let advance_to_brace = |idx: &mut usize| -> bool {
        while *idx < len {
            skip_ws_and_comments(idx);
            if *idx >= len {
                return false;
            }
            match bytes[*idx] {
                b'{' => return true,
                b'"' => {
                    if !skip_string(idx) {
                        return false;
                    }
                }
                b'(' => {
                    if !skip_parens(idx) {
                        return false;
                    }
                }
                b'}' => return false,
                _ => *idx += 1,
            }
        }
        false
    };

    let mut total_operations = 0_usize;
    let mut subscription_count = 0_usize;
    let mut matched_subscription_field: Option<Option<&'a str>> = None;
    let mut matched_count = 0_usize;
    let mut shorthand_field: Option<Option<&'a str>> = None;

    loop {
        skip_ws_and_comments(&mut i);
        if i >= len {
            break;
        }
        if bytes[i] == b'{' {
            total_operations += 1;
            let field = parse_selection_set(&mut i).ok()?;
            shorthand_field = Some(field);
            continue;
        }

        let keyword = scan_ident(&mut i)?;
        match keyword {
            "fragment" => {
                if !advance_to_brace(&mut i) || !skip_selection_set(&mut i) {
                    return None;
                }
            }
            "query" | "mutation" => {
                total_operations += 1;
                if !advance_to_brace(&mut i) || !skip_selection_set(&mut i) {
                    return None;
                }
            }
            "subscription" => {
                total_operations += 1;
                subscription_count += 1;
                skip_ws_and_comments(&mut i);
                let op_name = if i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                    scan_ident(&mut i)
                } else {
                    None
                };
                if !advance_to_brace(&mut i) {
                    return None;
                }
                let field = parse_selection_set(&mut i).ok()?;
                if let Some(wanted) = operation_name {
                    if op_name == Some(wanted) {
                        matched_count += 1;
                        matched_subscription_field = Some(field);
                    }
                } else {
                    matched_subscription_field = Some(field);
                }
            }
            _ => return None,
        }
    }

    if operation_name.is_some() {
        if matched_count == 1 {
            matched_subscription_field.flatten()
        } else {
            None
        }
    } else if total_operations == 1 && subscription_count == 1 {
        matched_subscription_field.flatten()
    } else if total_operations == 1 && subscription_count == 0 {
        shorthand_field.flatten()
    } else {
        None
    }
}

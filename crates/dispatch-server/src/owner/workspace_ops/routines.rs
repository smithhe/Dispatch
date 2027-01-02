//! Owner workspace Routine CRUD and 5-field cron expression validation.

use std::collections::HashMap;

use chrono::Utc;
use dispatch_core::{AgentId, ProductId};

use crate::db::{ProjectStatus, RoutineRecord};

use super::super::OwnerError;
use super::super::backend::RoutineMutation;
use super::super::service::{OwnerService, generate_random_hex_id, validate_non_empty_bounded};
use super::super::types::{
    CreateRoutineRequest, OwnerRoutineItem, RoutineListResponse, UpdateRoutineRequest,
};
use super::shared::MAX_TITLE_LEN;

const MAX_CRON_LEN: usize = 120;
const MAX_PROMPT_TEMPLATE_LEN: usize = 16_384;
const MAX_ROUTINE_ID_LEN: usize = 128;

impl OwnerService {
    /// `GET /api/v1/routines`
    pub async fn list_routines(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<RoutineListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(RoutineListResponse {
                org_id: None,
                routines: Vec::new(),
            });
        };

        let routines = self.backend.list_routines_for_org(&org_id).await?;
        let products = self.backend.list_products_for_org(&org_id).await?;
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let product_names: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let agent_names: HashMap<AgentId, String> = agents
            .into_iter()
            .map(|a| (a.id().clone(), a.name().to_string()))
            .collect();

        let items = routines
            .into_iter()
            .map(|r| routine_to_item(r, &product_names, &agent_names))
            .collect();

        Ok(RoutineListResponse {
            org_id: Some(org_id),
            routines: items,
        })
    }

    /// `POST /api/v1/routines`
    pub async fn create_routine(
        &self,
        req: CreateRoutineRequest,
    ) -> Result<OwnerRoutineItem, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let name = validate_non_empty_bounded(
            &req.name,
            MAX_TITLE_LEN,
            "routine name must not be empty",
            "routine name exceeds maximum length",
        )?;
        let schedule_cron = validate_cron_expression(&req.schedule_cron)?;
        let prompt_template = validate_non_empty_bounded(
            &req.prompt_template,
            MAX_PROMPT_TEMPLATE_LEN,
            "prompt_template must not be empty",
            "prompt_template exceeds maximum length",
        )?;

        let product_record = self
            .backend
            .get_product(&org_id, &req.product_id)
            .await?
            .ok_or(OwnerError::NotFound("product not found in organization"))?;
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create routines under an archived product",
            ));
        }

        if self
            .backend
            .get_product_policy(&org_id, &req.product_id)
            .await?
            .is_none()
        {
            return Err(OwnerError::NotFound("product not found in organization"));
        }

        if let Some(ref project_id) = req.project_id {
            let project = self
                .backend
                .get_project(&org_id, project_id)
                .await?
                .ok_or(OwnerError::NotFound("project not found in organization"))?;
            if project.product_id != req.product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the specified product",
                ));
            }
            if matches!(
                project.status,
                ProjectStatus::Completed | ProjectStatus::Cancelled
            ) {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }

        let mut agent_names = HashMap::new();
        if let Some(ref agent_id) = req.assigned_agent_id {
            let agent =
                self.backend
                    .get_agent(&org_id, agent_id)
                    .await?
                    .ok_or(OwnerError::BadRequest(
                        "assigned agent does not exist in organization",
                    ))?;
            agent_names.insert(agent.id().clone(), agent.name().to_string());
        }

        let now = Utc::now();
        let record = RoutineRecord {
            id: generate_random_hex_id("rtn_")?,
            org_id,
            product_id: req.product_id,
            project_id: req.project_id,
            assigned_agent_id: req.assigned_agent_id,
            name,
            schedule_cron,
            prompt_template,
            enabled: req.enabled.unwrap_or(true),
            last_run_at: None,
            next_run_at: None,
            created_at: now,
            updated_at: now,
        };

        let mut product_names = HashMap::new();
        product_names.insert(
            product_record.product.id().clone(),
            product_record.product.name().to_string(),
        );
        self.backend.create_routine(&record).await?;
        Ok(routine_to_item(record, &product_names, &agent_names))
    }

    /// `PATCH /api/v1/routines/{routine_id}`
    pub async fn update_routine(
        &self,
        requested_org_id: Option<&str>,
        routine_id: &str,
        req: UpdateRoutineRequest,
    ) -> Result<OwnerRoutineItem, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("routine not found"));
        };
        validate_routine_id(routine_id)?;

        if req.clear_project_id && req.project_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both project_id and clear_project_id",
            ));
        }
        if req.clear_assigned_agent_id && req.assigned_agent_id.is_some() {
            return Err(OwnerError::BadRequest(
                "cannot set both assigned_agent_id and clear_assigned_agent_id",
            ));
        }

        let name = match req.name.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_TITLE_LEN,
                "routine name must not be empty",
                "routine name exceeds maximum length",
            )?),
            None => None,
        };
        let schedule_cron = match req.schedule_cron.as_deref() {
            Some(raw) => Some(validate_cron_expression(raw)?),
            None => None,
        };
        let prompt_template = match req.prompt_template.as_deref() {
            Some(raw) => Some(validate_non_empty_bounded(
                raw,
                MAX_PROMPT_TEMPLATE_LEN,
                "prompt_template must not be empty",
                "prompt_template exceeds maximum length",
            )?),
            None => None,
        };

        let mutation = RoutineMutation {
            name,
            schedule_cron,
            prompt_template,
            enabled: req.enabled,
            project_id: if req.clear_project_id {
                Some(None)
            } else {
                req.project_id.map(Some)
            },
            assigned_agent_id: if req.clear_assigned_agent_id {
                Some(None)
            } else {
                req.assigned_agent_id.map(Some)
            },
        };

        let updated = self
            .backend
            .mutate_routine(&org_id, routine_id, &mutation)
            .await?;
        if !updated {
            return Err(OwnerError::NotFound("routine not found"));
        }

        let record = self
            .backend
            .get_routine(&org_id, routine_id)
            .await?
            .ok_or(OwnerError::NotFound("routine not found"))?;
        let products = self.backend.list_products_for_org(&org_id).await?;
        let product_names: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let agents = self.backend.list_agents_for_org(&org_id).await?;
        let agent_names: HashMap<AgentId, String> = agents
            .into_iter()
            .map(|a| (a.id().clone(), a.name().to_string()))
            .collect();
        Ok(routine_to_item(record, &product_names, &agent_names))
    }
}

fn routine_to_item(
    record: RoutineRecord,
    product_names: &HashMap<ProductId, String>,
    agent_names: &HashMap<AgentId, String>,
) -> OwnerRoutineItem {
    let product_name = product_names.get(&record.product_id).cloned();
    let assigned_agent_name = record
        .assigned_agent_id
        .as_ref()
        .and_then(|id| agent_names.get(id).cloned());
    OwnerRoutineItem {
        id: record.id,
        org_id: record.org_id,
        product_id: record.product_id,
        product_name,
        project_id: record.project_id,
        assigned_agent_id: record.assigned_agent_id,
        assigned_agent_name,
        name: record.name,
        schedule_cron: record.schedule_cron,
        prompt_template: record.prompt_template,
        enabled: record.enabled,
        last_run_at: record.last_run_at,
        next_run_at: record.next_run_at,
        created_at: record.created_at,
        updated_at: record.updated_at,
    }
}

fn validate_routine_id(raw: &str) -> Result<(), OwnerError> {
    if raw.is_empty()
        || raw.len() > MAX_ROUTINE_ID_LEN
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(OwnerError::BadRequest("invalid routine identifier"));
    }
    Ok(())
}

/// Validates a standard 5-field cron expression (`min hour dom month dow`).
pub(crate) fn validate_cron_expression(raw: &str) -> Result<String, OwnerError> {
    let trimmed = validate_non_empty_bounded(
        raw,
        MAX_CRON_LEN,
        "schedule_cron must not be empty",
        "schedule_cron exceeds maximum length",
    )?;
    if !trimmed.is_ascii() {
        return Err(OwnerError::BadRequest(
            "schedule_cron must be a valid 5-field ASCII cron expression",
        ));
    }
    let fields: Vec<&str> = trimmed.split_ascii_whitespace().collect();
    if fields.len() != 5 {
        return Err(OwnerError::BadRequest(
            "schedule_cron must have exactly 5 fields (minute hour day-of-month month day-of-week)",
        ));
    }

    const BOUNDS: [(u32, u32); 5] = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
    for (field, (min, max)) in fields.iter().zip(BOUNDS.iter()) {
        for part in field.split(',') {
            if part.is_empty() {
                return Err(OwnerError::BadRequest("invalid cron expression field"));
            }
            let (range_part, step_part) = match part.split_once('/') {
                Some((r, s)) => (r, Some(s)),
                None => (part, None),
            };
            if let Some(step_raw) = step_part {
                let step = parse_cron_uint(step_raw, "invalid cron step value")?;
                if step == 0 || step > *max {
                    return Err(OwnerError::BadRequest("cron step value out of range"));
                }
            }
            if range_part == "*" {
                continue;
            }
            if let Some((start_raw, end_raw)) = range_part.split_once('-') {
                let start = parse_cron_uint(start_raw, "invalid cron range start")?;
                let end = parse_cron_uint(end_raw, "invalid cron range end")?;
                if start < *min || end > *max || start > end {
                    return Err(OwnerError::BadRequest("cron range out of bounds"));
                }
            } else {
                let value = parse_cron_uint(range_part, "invalid cron numeric value")?;
                if value < *min || value > *max {
                    return Err(OwnerError::BadRequest("cron value out of bounds"));
                }
            }
        }
    }

    Ok(fields.join(" "))
}

fn parse_cron_uint(raw: &str, err_msg: &'static str) -> Result<u32, OwnerError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(OwnerError::BadRequest(err_msg));
    }
    raw.parse::<u32>()
        .map_err(|_| OwnerError::BadRequest(err_msg))
}

#[cfg(test)]
mod tests {
    use super::validate_cron_expression;

    #[test]
    fn cron_validator_accepts_valid_5_field_expressions_and_rejects_malformed() {
        assert_eq!(
            validate_cron_expression("  0 9 * * 1-5 ").unwrap(),
            "0 9 * * 1-5"
        );
        assert_eq!(
            validate_cron_expression("*/15 0-23 1,15 * 0").unwrap(),
            "*/15 0-23 1,15 * 0"
        );

        for invalid in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "*/0 * * * *",
            "5-2 * * * *",
            "foo * * * *",
            "+5 * * * *",
            "*/+5 * * * *",
            "1-+5 * * * *",
        ] {
            assert!(
                validate_cron_expression(invalid).is_err(),
                "expected invalid cron `{invalid}` to fail"
            );
        }
    }
}

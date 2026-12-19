use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::ids::{OrgId, ProductId};

/// Maximum length in bytes/characters for a [`Product`] display name.
pub const MAX_PRODUCT_NAME_LEN: usize = 200;

/// Maximum length in bytes/characters for a [`Product`] URL slug.
pub const MAX_PRODUCT_SLUG_LEN: usize = 128;

/// Maximum length in bytes/characters for a [`Product`] description.
pub const MAX_PRODUCT_DESCRIPTION_LEN: usize = 4096;

/// Validation errors returned when constructing or mutating a first-class [`Product`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProductError {
    #[error("{field} must not be empty")]
    EmptyField { field: &'static str },
    #[error("{field} exceeds maximum length of {max} characters")]
    TooLong { field: &'static str, max: usize },
    #[error(
        "product slug must be 1..=128 lowercase ASCII alphanumeric characters with optional single hyphens"
    )]
    InvalidSlug,
    #[error("unknown product status `{0}`")]
    InvalidStatus(String),
}

/// Lifecycle status of a first-class [`Product`].
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ProductStatus {
    #[default]
    Active,
    Paused,
    Archived,
}

impl ProductStatus {
    pub const ALL: [Self; 3] = [Self::Active, Self::Paused, Self::Archived];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Archived => "archived",
        }
    }

    pub const fn is_archived(self) -> bool {
        matches!(self, Self::Archived)
    }
}

impl fmt::Display for ProductStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProductStatus {
    type Err = ProductError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "archived" => Ok(Self::Archived),
            other => Err(ProductError::InvalidStatus(other.to_string())),
        }
    }
}

/// Validates a lowercase ASCII alphanumeric slug with optional single hyphens (matching
/// `Organization` slug rules).
pub fn validate_product_slug(slug: &str) -> Result<(), ProductError> {
    if slug.is_empty()
        || slug.len() > MAX_PRODUCT_SLUG_LEN
        || slug.starts_with('-')
        || slug.ends_with('-')
        || slug.contains("--")
        || !slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(ProductError::InvalidSlug);
    }
    Ok(())
}

/// Derives a canonical valid lowercase slug from an arbitrary product name or identifier.
pub fn slugify_product_name(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_hyphen = true;

    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_hyphen = false;
        } else if !prev_hyphen {
            out.push('-');
            prev_hyphen = true;
        }
    }

    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        return "product".to_string();
    }

    let bounded = if trimmed.len() > MAX_PRODUCT_SLUG_LEN {
        trimmed[..MAX_PRODUCT_SLUG_LEN].trim_end_matches('-')
    } else {
        trimmed
    };

    if bounded.is_empty() {
        "product".to_string()
    } else {
        bounded.to_string()
    }
}

/// Derives a friendly non-empty display name from a [`ProductId`] (used for backfills and test
/// seeding when only a policy ID is supplied).
pub fn default_product_name_from_id(product_id: &ProductId) -> String {
    let raw = product_id.as_str();
    let stripped = strip_product_id_prefix(raw);
    let source = if stripped.chars().any(|c| c.is_ascii_alphanumeric()) {
        stripped
    } else {
        raw
    };

    let words: Vec<String> = source
        .split(['_', '-', '.'])
        .filter(|segment| !segment.is_empty())
        .map(|segment| {
            let mut chars = segment.chars();
            match chars.next() {
                Some(first) => {
                    let mut word = String::new();
                    word.extend(first.to_uppercase());
                    word.push_str(&chars.as_str().to_lowercase());
                    word
                }
                None => String::new(),
            }
        })
        .collect();

    let joined = words.join(" ");
    let candidate = if joined.trim().is_empty() {
        raw.to_string()
    } else {
        joined
    };
    candidate.chars().take(MAX_PRODUCT_NAME_LEN).collect()
}

fn strip_product_id_prefix(raw: &str) -> &str {
    let lower = raw.to_ascii_lowercase();
    for prefix in ["prod_", "prod-", "proj_", "proj-"] {
        if lower.starts_with(prefix) {
            return raw[prefix.len()..].trim_start_matches(['_', '-']);
        }
    }
    raw
}

fn validate_name(raw: &str) -> Result<String, ProductError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProductError::EmptyField {
            field: "product name",
        });
    }
    if trimmed.chars().count() > MAX_PRODUCT_NAME_LEN {
        return Err(ProductError::TooLong {
            field: "product name",
            max: MAX_PRODUCT_NAME_LEN,
        });
    }
    Ok(trimmed.to_string())
}

fn validate_description(raw: &str) -> Result<String, ProductError> {
    if raw.chars().count() > MAX_PRODUCT_DESCRIPTION_LEN {
        return Err(ProductError::TooLong {
            field: "product description",
            max: MAX_PRODUCT_DESCRIPTION_LEN,
        });
    }
    Ok(raw.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawProduct {
    id: ProductId,
    org_id: OrgId,
    name: String,
    slug: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    status: ProductStatus,
}

/// First-class Product entity representing a long-lived product or system within an
/// [`crate::Organization`].
///
/// Safety permissions and guardrail ceilings are modeled separately in [`crate::ProductPolicy`]
/// attached to the product's `(org_id, id)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawProduct")]
pub struct Product {
    id: ProductId,
    org_id: OrgId,
    name: String,
    slug: String,
    description: String,
    status: ProductStatus,
}

impl TryFrom<RawProduct> for Product {
    type Error = ProductError;

    fn try_from(raw: RawProduct) -> Result<Self, Self::Error> {
        Self::new(
            raw.id,
            raw.org_id,
            raw.name,
            raw.slug,
            raw.description,
            raw.status,
        )
    }
}

impl Product {
    pub fn new(
        id: ProductId,
        org_id: OrgId,
        name: impl Into<String>,
        slug: impl Into<String>,
        description: impl Into<String>,
        status: ProductStatus,
    ) -> Result<Self, ProductError> {
        let name = validate_name(&name.into())?;
        let slug = slug.into();
        validate_product_slug(&slug)?;
        let description = validate_description(&description.into())?;
        Ok(Self {
            id,
            org_id,
            name,
            slug,
            description,
            status,
        })
    }

    pub fn id(&self) -> &ProductId {
        &self.id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn slug(&self) -> &str {
        &self.slug
    }

    pub fn description(&self) -> &str {
        &self.description
    }

    pub const fn status(&self) -> ProductStatus {
        self.status
    }

    pub fn set_name(&mut self, name: impl Into<String>) -> Result<(), ProductError> {
        self.name = validate_name(&name.into())?;
        Ok(())
    }

    pub fn set_description(&mut self, description: impl Into<String>) -> Result<(), ProductError> {
        self.description = validate_description(&description.into())?;
        Ok(())
    }

    pub fn set_status(&mut self, status: ProductStatus) {
        self.status = status;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn product_validates_name_slug_description_and_roundtrips_json() {
        let product = Product::new(
            ProductId::new("prod_01abcdef").unwrap(),
            OrgId::new("org_acme").unwrap(),
            "  Dispatch Core  ",
            "dispatch-core",
            "Long-lived orchestration control plane.",
            ProductStatus::Active,
        )
        .expect("valid product");

        assert_eq!(product.name(), "Dispatch Core");
        assert_eq!(product.slug(), "dispatch-core");
        assert_eq!(
            product.description(),
            "Long-lived orchestration control plane."
        );
        assert_eq!(product.status(), ProductStatus::Active);

        let json = serde_json::to_string(&product).expect("serialize product");
        let decoded: Product = serde_json::from_str(&json).expect("deserialize product");
        assert_eq!(decoded, product);

        // Rejects empty name, invalid slugs, overly long descriptions, and unknown JSON fields.
        assert_eq!(
            Product::new(
                ProductId::new("prod_1").unwrap(),
                OrgId::new("org_acme").unwrap(),
                "   ",
                "valid-slug",
                "",
                ProductStatus::Active,
            ),
            Err(ProductError::EmptyField {
                field: "product name"
            })
        );
        for bad_slug in [
            "",
            "Upper",
            "-leading",
            "trailing-",
            "double--hyphen",
            "under_score",
            "with space",
            "dot.slug",
        ] {
            assert_eq!(
                validate_product_slug(bad_slug),
                Err(ProductError::InvalidSlug),
                "expected invalid slug for `{bad_slug}`"
            );
        }
        assert!(
            Product::new(
                ProductId::new("prod_1").unwrap(),
                OrgId::new("org_acme").unwrap(),
                "Valid",
                "valid",
                "x".repeat(MAX_PRODUCT_DESCRIPTION_LEN + 1),
                ProductStatus::Paused,
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<Product>(
                r#"{"id":"prod_1","org_id":"org_acme","name":"Valid","slug":"valid","extra":true}"#
            )
            .is_err()
        );
    }

    #[test]
    fn slugify_and_default_name_helpers_handle_tricky_inputs() {
        assert_eq!(
            slugify_product_name("Dispatch Core v2!"),
            "dispatch-core-v2"
        );
        assert_eq!(slugify_product_name("   ---   "), "product");
        assert_eq!(slugify_product_name("A__B..C"), "a-b-c");
        assert!(validate_product_slug(&slugify_product_name(&"a".repeat(200))).is_ok());

        assert_eq!(
            default_product_name_from_id(&ProductId::new("prod_dispatch_api").unwrap()),
            "Dispatch Api"
        );
        assert_eq!(
            default_product_name_from_id(&ProductId::new("proj-billing").unwrap()),
            "Billing"
        );
        assert_eq!(
            default_product_name_from_id(&ProductId::new("___").unwrap()),
            "___"
        );
    }
}

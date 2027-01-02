//! Environment lookup and typed-parsing helpers shared across config loaders.

use super::error::ConfigError;

pub(super) struct EnvReader<F> {
    pub(super) lookup: F,
}

impl<F> EnvReader<F>
where
    F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
{
    pub(super) fn get_non_empty(
        &mut self,
        key: &'static str,
    ) -> Result<Option<String>, ConfigError> {
        Ok((self.lookup)(key)?
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty()))
    }

    pub(super) fn get_or(
        &mut self,
        key: &'static str,
        default: &str,
    ) -> Result<String, ConfigError> {
        Ok(self
            .get_non_empty(key)?
            .unwrap_or_else(|| default.to_string()))
    }

    pub(super) fn parse_i64(
        &mut self,
        key: &'static str,
        default: i64,
    ) -> Result<i64, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<i64>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
    }

    pub(super) fn parse_i32(
        &mut self,
        key: &'static str,
        default: i32,
    ) -> Result<i32, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<i32>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
    }

    pub(super) fn parse_u32(
        &mut self,
        key: &'static str,
        default: u32,
    ) -> Result<u32, ConfigError> {
        match self.get_non_empty(key)? {
            Some(raw) => raw
                .parse::<u32>()
                .map_err(|_| ConfigError::InvalidValue { key, value: raw }),
            None => Ok(default),
        }
    }
}

pub(super) fn read_optional_no_control<F>(
    reader: &mut EnvReader<F>,
    key: &'static str,
    redact_error: bool,
) -> Result<Option<String>, ConfigError>
where
    F: FnMut(&'static str) -> Result<Option<String>, ConfigError>,
{
    match (reader.lookup)(key)? {
        Some(raw) => {
            if raw.chars().any(char::is_control) {
                return Err(ConfigError::InvalidValue {
                    key,
                    value: if redact_error {
                        "<redacted>".to_string()
                    } else {
                        "<invalid value>".to_string()
                    },
                });
            }
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        None => Ok(None),
    }
}

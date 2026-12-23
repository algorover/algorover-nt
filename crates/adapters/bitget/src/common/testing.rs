//! Test helpers for Bitget live private endpoints.

use std::{env, fs, path::PathBuf};

/// Demo credentials loaded from an account file.
#[derive(Clone, Debug)]
pub struct BitgetDemoCredentials {
    /// API key.
    pub api_key: String,
    /// API secret.
    pub api_secret: String,
    /// API passphrase.
    pub api_passphrase: String,
}

/// Loads the `bitget3` credentials from the account file named by `BITGET_ACCOUNT_YAML`.
///
/// # Errors
///
/// Returns an error when the variable is unset, the file is missing or the `bitget3` block cannot be parsed.
pub fn load_bitget3_demo_credentials() -> anyhow::Result<BitgetDemoCredentials> {
    let path = env::var_os("BITGET_ACCOUNT_YAML")
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("BITGET_ACCOUNT_YAML is not set"))?;
    let text = fs::read_to_string(&path)
        .map_err(|err| anyhow::anyhow!("read {}: {err}", path.display()))?;

    let mut in_bitget3 = false;
    let mut api_key = None;
    let mut api_secret = None;
    let mut api_passphrase = None;
    for line in text.lines() {
        if line.trim_end() == "  bitget3:" {
            in_bitget3 = true;
            continue;
        }
        if !in_bitget3 {
            continue;
        }
        if line.starts_with("  ") && !line.starts_with("    ") && line.trim().ends_with(':') {
            break;
        }
        let trimmed = line.trim();
        let Some((key, value)) = trimmed.split_once(':') else {
            continue;
        };
        let value = value.trim().trim_matches('"').to_owned();
        match key.trim() {
            "apiKey" => api_key = Some(value),
            "apiSecret" => api_secret = Some(value),
            "apiPassword" => api_passphrase = Some(value),
            _ => {}
        }
    }

    Ok(BitgetDemoCredentials {
        api_key: api_key.ok_or_else(|| anyhow::anyhow!("bitget3.apiKey missing"))?,
        api_secret: api_secret.ok_or_else(|| anyhow::anyhow!("bitget3.apiSecret missing"))?,
        api_passphrase: api_passphrase
            .ok_or_else(|| anyhow::anyhow!("bitget3.apiPassword missing"))?,
    })
}

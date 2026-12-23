//! Test helpers for Gate.io live private endpoints.

use std::{env, fs};

/// Demo (testnet) credentials for signed Gate.io requests.
#[derive(Clone, Debug)]
pub struct GateioDemoCredentials {
    /// API key.
    pub api_key: String,
    /// API secret.
    pub api_secret: String,
}

/// Loads Gate.io testnet credentials, or `None` when none are configured.
///
/// Resolution order:
/// 1. `GATEIO_DEMO_API_KEY` / `GATEIO_DEMO_API_SECRET` environment variables.
/// 2. The `test.gateio` block of the account file named by `GATEIO_ACCOUNT_YAML`.
///
/// Live private tests skip themselves when this returns `None`.
#[must_use]
pub fn load_gateio_demo_credentials() -> Option<GateioDemoCredentials> {
    if let (Ok(api_key), Ok(api_secret)) = (
        env::var("GATEIO_DEMO_API_KEY"),
        env::var("GATEIO_DEMO_API_SECRET"),
    ) && !api_key.is_empty()
        && !api_secret.is_empty()
    {
        return Some(GateioDemoCredentials {
            api_key,
            api_secret,
        });
    }

    let path = env::var_os("GATEIO_ACCOUNT_YAML")?;
    let text = fs::read_to_string(path).ok()?;
    parse_account_yaml(&text, "test", "gateio")
}

/// Extracts `api_key` / `api_secret` from `<section>.<exchange>` of an account file.
fn parse_account_yaml(
    text: &str,
    section: &str,
    exchange: &str,
) -> Option<GateioDemoCredentials> {
    let section_header = format!("{section}:");
    let exchange_header = format!("  {exchange}:");

    let mut in_section = false;
    let mut in_exchange = false;
    let mut api_key = None;
    let mut api_secret = None;

    for line in text.lines() {
        let trimmed_end = line.trim_end();
        if !line.starts_with(' ') && !trimmed_end.is_empty() {
            in_section = trimmed_end == section_header;
            in_exchange = false;
            continue;
        }
        if !in_section {
            continue;
        }
        if trimmed_end == exchange_header {
            in_exchange = true;
            continue;
        }
        if !in_exchange {
            continue;
        }
        // A new key at the exchange indentation level ends the block.
        if line.starts_with("  ") && !line.starts_with("    ") {
            break;
        }

        let trimmed = line.trim();
        if trimmed.starts_with('#') {
            continue;
        }
        let Some((key, value)) = trimmed.split_once(':') else {
            continue;
        };
        let value = value.trim().trim_matches('"').to_owned();
        match key.trim() {
            "apiKey" => api_key = Some(value),
            "apiSecret" => api_secret = Some(value),
            _ => {}
        }
    }

    match (api_key, api_secret) {
        (Some(api_key), Some(api_secret)) if !api_key.is_empty() && !api_secret.is_empty() => {
            Some(GateioDemoCredentials {
                api_key,
                api_secret,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::parse_account_yaml;

    const SAMPLE: &str = r#"
pro:
  gateio:
    apiKey: "pro-key"
    apiSecret: "pro-secret"

test:
  bitget3:
    apiKey: "bitget-key"
    apiSecret: "bitget-secret"
    apiPassword: "bitget-pass"
  gateio:
    apiKey: "test-key"
    apiSecret: "test-secret"
  bybit5:
    apiKey: "bybit-key"
    apiSecret: "bybit-secret"
"#;

    #[test]
    fn reads_credentials_from_requested_section() {
        let credentials = parse_account_yaml(SAMPLE, "test", "gateio").unwrap();
        assert_eq!(credentials.api_key, "test-key");
        assert_eq!(credentials.api_secret, "test-secret");

        let credentials = parse_account_yaml(SAMPLE, "pro", "gateio").unwrap();
        assert_eq!(credentials.api_key, "pro-key");
    }

    #[test]
    fn returns_none_for_missing_or_empty_blocks() {
        assert!(parse_account_yaml(SAMPLE, "test", "okex5").is_none());
        assert!(parse_account_yaml(SAMPLE, "staging", "gateio").is_none());
        assert!(
            parse_account_yaml("test:\n  gateio:\n    apiKey: \"\"\n", "test", "gateio").is_none(),
        );
    }
}

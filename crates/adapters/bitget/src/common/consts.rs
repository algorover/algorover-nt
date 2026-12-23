//! Core constants shared by the Bitget adapter.

use std::sync::LazyLock;

use nautilus_model::identifiers::Venue;
use ustr::Ustr;

/// Venue identifier.
pub const BITGET: &str = "BITGET";

/// Static Bitget venue instance.
pub static BITGET_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::new(Ustr::from(BITGET)));

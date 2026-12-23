//! Gate.io venue constants.

use std::sync::LazyLock;

use nautilus_model::identifiers::Venue;
use ustr::Ustr;

/// Gate.io venue string.
pub const GATEIO: &str = "GATEIO";

/// Gate.io venue identifier.
pub static GATEIO_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::new(Ustr::from(GATEIO)));

/// Header carrying the broker channel ID on REST requests and inside `payload.req_header` of
/// WebSocket order placements.
pub const CHANNEL_ID_HEADER: &str = "X-Gate-Channel-Id";

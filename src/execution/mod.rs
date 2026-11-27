pub mod futures;
pub mod spot;

use barter_execution::order::OrderKind;
use barter_instrument::Side;

#[derive(Debug, Clone)]
pub struct BinanceExecutionConfig {
    pub api_key: String,
    pub api_secret: String,
    pub testnet: bool,
    pub futures_leverage: u32,
    pub futures_isolated: bool,
}

impl BinanceExecutionConfig {
    pub fn endpoint_label(&self) -> &'static str {
        if self.testnet {
            "testnet"
        } else {
            "production"
        }
    }
}

pub fn spot_side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

pub fn spot_order_type_str(kind: OrderKind) -> &'static str {
    match kind {
        OrderKind::Market => "MARKET",
        OrderKind::Limit => "LIMIT",
    }
}

pub fn futures_side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

pub fn futures_order_type_str(kind: OrderKind) -> &'static str {
    match kind {
        OrderKind::Market => "MARKET",
        OrderKind::Limit => "LIMIT",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_testnet_flag_selects_testnet_mode() {
        let test_cfg = BinanceExecutionConfig {
            api_key: "k".into(),
            api_secret: "s".into(),
            testnet: true,
            futures_leverage: 3,
            futures_isolated: true,
        };
        let prod_cfg = BinanceExecutionConfig {
            testnet: false,
            ..test_cfg.clone()
        };
        assert_eq!(test_cfg.endpoint_label(), "testnet");
        assert_eq!(prod_cfg.endpoint_label(), "production");
    }

    #[test]
    fn test_side_and_order_kind_conversions_spot_and_futures() {
        assert_eq!(spot_side_str(Side::Buy), "BUY");
        assert_eq!(spot_side_str(Side::Sell), "SELL");
        assert_eq!(spot_order_type_str(OrderKind::Market), "MARKET");
        assert_eq!(spot_order_type_str(OrderKind::Limit), "LIMIT");

        assert_eq!(futures_side_str(Side::Buy), "BUY");
        assert_eq!(futures_side_str(Side::Sell), "SELL");
        assert_eq!(futures_order_type_str(OrderKind::Market), "MARKET");
        assert_eq!(futures_order_type_str(OrderKind::Limit), "LIMIT");
    }
}

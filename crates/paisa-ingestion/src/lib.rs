use paisa_core::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentEvent {
    pub event_id: EventId,
    pub idempotency_key: String,
    pub source_system: String,
    pub payment_ref: String,
    pub merchant_id: String,
    pub amount_minor: i64,
    pub currency: Currency,
    pub status: String,
    pub event_type: String,
    pub event_timestamp: i64,
    pub received_timestamp: i64,
    pub schema_version: u32,
}

impl PaymentEvent {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.amount_minor < 0 { return Err(CoreError::NegativeBalance); }
        Ok(())
    }
}

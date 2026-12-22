//! Schemaless write payload and its builder.

use taos_error::Error;

#[repr(C)]
#[derive(Default, Debug, Copy, Clone)]
pub enum SchemalessProtocol {
    Unknown = 0,
    #[default]
    Line,
    Telnet,
    Json,
}

#[repr(C)]
#[derive(Default, Debug, Copy, Clone)]
pub enum SchemalessPrecision {
    NonConfigured = 0,
    Hours,
    Minutes,
    Seconds,
    #[default]
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl From<SchemalessPrecision> for String {
    fn from(precision: SchemalessPrecision) -> Self {
        match precision {
            SchemalessPrecision::Millisecond => "ms".to_string(),
            SchemalessPrecision::Microsecond => "us".to_string(),
            SchemalessPrecision::Nanosecond => "ns".to_string(),
            _ => todo!(),
        }
    }
}

#[derive(Default, Debug)]
pub struct SmlData {
    protocol: SchemalessProtocol,
    precision: SchemalessPrecision,
    data: Vec<String>,
    ttl: Option<i32>,
    req_id: Option<u64>,
}

#[derive(Default, Clone, Debug)]
pub struct SmlDataBuilder {
    protocol: Option<SchemalessProtocol>,
    precision: Option<SchemalessPrecision>,
    data: Option<Vec<String>>,
    ttl: Option<Option<i32>>,
    req_id: Option<Option<u64>>,
}

#[derive(Debug, thiserror::Error)]
pub enum SmlDataBuilderError {
    #[error("Field not initialized: {0}")]
    UninitializedField(&'static str),
    #[error("{0}")]
    ValidationError(String),
}

impl SmlDataBuilder {
    pub fn create_empty() -> Self {
        Self::default()
    }

    pub fn protocol<VALUE: Into<SchemalessProtocol>>(&mut self, value: VALUE) -> &mut Self {
        self.protocol = Some(value.into());
        self
    }

    pub fn precision<VALUE: Into<SchemalessPrecision>>(&mut self, value: VALUE) -> &mut Self {
        self.precision = Some(value.into());
        self
    }

    pub fn data<VALUE: Into<Vec<String>>>(&mut self, value: VALUE) -> &mut Self {
        self.data = Some(value.into());
        self
    }

    pub fn ttl<VALUE: Into<i32>>(&mut self, value: VALUE) -> &mut Self {
        self.ttl = Some(Some(value.into()));
        self
    }

    pub fn req_id<VALUE: Into<u64>>(&mut self, value: VALUE) -> &mut Self {
        self.req_id = Some(Some(value.into()));
        self
    }

    pub fn build(&self) -> std::result::Result<SmlData, SmlDataBuilderError> {
        Ok(SmlData {
            protocol: self
                .protocol
                .ok_or(SmlDataBuilderError::UninitializedField("protocol"))?,
            precision: self.precision.unwrap_or_default(),
            data: self
                .data
                .clone()
                .ok_or(SmlDataBuilderError::UninitializedField("data"))?,
            ttl: self.ttl.unwrap_or_default(),
            req_id: self.req_id.unwrap_or_default(),
        })
    }
}

impl SmlData {
    #[inline]
    pub fn protocol(&self) -> SchemalessProtocol {
        self.protocol
    }

    #[inline]
    pub fn precision(&self) -> SchemalessPrecision {
        self.precision
    }

    #[inline]
    pub fn data(&self) -> &Vec<String> {
        &self.data
    }

    #[inline]
    pub fn ttl(&self) -> Option<i32> {
        self.ttl
    }

    #[inline]
    pub fn req_id(&self) -> Option<u64> {
        self.req_id
    }
}

impl From<SmlDataBuilderError> for Error {
    fn from(value: SmlDataBuilderError) -> Self {
        Error::from_any(value)
    }
}

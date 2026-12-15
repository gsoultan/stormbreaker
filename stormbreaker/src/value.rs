//! Values crossing the driver port, and the mapping from Rust types to them.

use crate::error::DecodeError;
use crate::schema::ColumnType;

/// One bound argument or one decoded column.
///
/// A NULL carries its column type: PostgreSQL types every parameter, and an
/// untyped NULL bound as `bigint` into a `text` column is an error there.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null(ColumnType),
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Value {
    /// A short name for the variant, for error messages.
    pub fn kind_name(&self) -> &'static str {
        match self {
            Value::Null(_) => "NULL",
            Value::Bool(_) => "bool",
            Value::I16(_) => "i16",
            Value::I32(_) => "i32",
            Value::I64(_) => "i64",
            Value::F32(_) => "f32",
            Value::F64(_) => "f64",
            Value::Text(_) => "text",
            Value::Bytes(_) => "bytes",
        }
    }

    /// Whether this is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null(_))
    }

    fn as_i64(&self) -> Option<i64> {
        match *self {
            Value::I16(v) => Some(v.into()),
            Value::I32(v) => Some(v.into()),
            Value::I64(v) => Some(v),
            Value::Bool(b) => Some(b.into()),
            _ => None,
        }
    }
}

/// A row as the driver port hands it over: one value per selected column, in
/// select-list order.
pub type Row = Vec<Value>;

/// A Rust type that can be a column.
///
/// The derive reads `COLUMN_TYPE` and `NULLABLE` in a const context, so the
/// table definition a model carries is built by the compiler, not at start-up.
pub trait SqlType: Sized {
    const COLUMN_TYPE: ColumnType;
    const NULLABLE: bool = false;
    fn to_value(&self) -> Value;
    fn from_value(v: Value) -> Result<Self, DecodeError>;
}

macro_rules! int_type {
    ($t:ty, $ct:expr, $variant:ident, $name:literal) => {
        impl SqlType for $t {
            const COLUMN_TYPE: ColumnType = $ct;
            fn to_value(&self) -> Value {
                Value::$variant(*self)
            }
            fn from_value(v: Value) -> Result<Self, DecodeError> {
                // SQLite hands every integer back as i64, and PostgreSQL's
                // count(*) is bigint: widen and narrow here, checked.
                v.as_i64()
                    .and_then(|n| <$t>::try_from(n).ok())
                    .ok_or_else(|| DecodeError::new($name, &v))
            }
        }
    };
}

int_type!(i16, ColumnType::SmallInt, I16, "i16");
int_type!(i32, ColumnType::Int, I32, "i32");
int_type!(i64, ColumnType::BigInt, I64, "i64");

impl SqlType for bool {
    const COLUMN_TYPE: ColumnType = ColumnType::Bool;
    fn to_value(&self) -> Value {
        Value::Bool(*self)
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::Bool(b) => Ok(b),
            // SQLite and MySQL store booleans as integers.
            Value::I16(n) => Ok(n != 0),
            Value::I32(n) => Ok(n != 0),
            Value::I64(n) => Ok(n != 0),
            other => Err(DecodeError::new("bool", &other)),
        }
    }
}

impl SqlType for f64 {
    const COLUMN_TYPE: ColumnType = ColumnType::Double;
    fn to_value(&self) -> Value {
        Value::F64(*self)
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::F64(f) => Ok(f),
            Value::F32(f) => Ok(f.into()),
            ref other => other
                .as_i64()
                .map(|n| n as f64)
                .ok_or_else(|| DecodeError::new("f64", other)),
        }
    }
}

impl SqlType for f32 {
    const COLUMN_TYPE: ColumnType = ColumnType::Real;
    fn to_value(&self) -> Value {
        Value::F32(*self)
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::F32(f) => Ok(f),
            // SQLite has one REAL type, eight bytes wide.
            Value::F64(f) => Ok(f as f32),
            other => Err(DecodeError::new("f32", &other)),
        }
    }
}

impl SqlType for String {
    const COLUMN_TYPE: ColumnType = ColumnType::Text;
    fn to_value(&self) -> Value {
        Value::Text(self.clone())
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::Text(s) => Ok(s),
            other => Err(DecodeError::new("text", &other)),
        }
    }
}

impl SqlType for Vec<u8> {
    const COLUMN_TYPE: ColumnType = ColumnType::Bytes;
    fn to_value(&self) -> Value {
        Value::Bytes(self.clone())
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::Bytes(b) => Ok(b),
            other => Err(DecodeError::new("bytes", &other)),
        }
    }
}

impl<T: SqlType> SqlType for Option<T> {
    const COLUMN_TYPE: ColumnType = T::COLUMN_TYPE;
    const NULLABLE: bool = true;
    fn to_value(&self) -> Value {
        match self {
            Some(v) => v.to_value(),
            None => Value::Null(T::COLUMN_TYPE),
        }
    }
    fn from_value(v: Value) -> Result<Self, DecodeError> {
        match v {
            Value::Null(_) => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

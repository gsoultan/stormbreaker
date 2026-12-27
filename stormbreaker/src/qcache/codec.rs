//! The bytes of a cached result, and of a key's arguments.
//!
//! One encoding serves both: every [`Value`] variant has its own tag, so
//! `I32(1)` and `I64(1)` are two keys and replay as two types. A value is
//! written exactly (floats by their bits, timestamps to the nanosecond), so
//! a hit decodes into what the database returned.

use crate::schema::{ColumnType, Elem};
use crate::value::{Row, Value};

/// Changes whenever these bytes change meaning, so an entry written by an
/// older stormbreaker is never read by a newer one.
pub(crate) const VERSION: u8 = 1;

pub(crate) fn put_uvarint(b: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        b.push((n as u8) | 0x80);
        n >>= 7;
    }
    b.push(n as u8);
}

pub(crate) fn put_str(b: &mut Vec<u8>, s: &[u8]) {
    put_uvarint(b, s.len() as u64);
    b.extend_from_slice(s);
}

fn elem_tag(e: Elem) -> u8 {
    match e {
        Elem::Bool => 1,
        Elem::SmallInt => 2,
        Elem::Int => 3,
        Elem::BigInt => 4,
        Elem::Real => 5,
        Elem::Double => 6,
        Elem::Text => 7,
        Elem::Uuid => 8,
    }
}

fn elem_of(t: u8) -> Option<Elem> {
    Some(match t {
        1 => Elem::Bool,
        2 => Elem::SmallInt,
        3 => Elem::Int,
        4 => Elem::BigInt,
        5 => Elem::Real,
        6 => Elem::Double,
        7 => Elem::Text,
        8 => Elem::Uuid,
        _ => return None,
    })
}

fn put_type(b: &mut Vec<u8>, t: &ColumnType) {
    match t {
        ColumnType::Bool => b.push(1),
        ColumnType::SmallInt => b.push(2),
        ColumnType::Int => b.push(3),
        ColumnType::BigInt => b.push(4),
        ColumnType::Real => b.push(5),
        ColumnType::Double => b.push(6),
        ColumnType::Text => b.push(7),
        ColumnType::Varchar(n) => {
            b.push(8);
            put_uvarint(b, u64::from(*n));
        }
        ColumnType::Bytes => b.push(9),
        ColumnType::Uuid => b.push(10),
        ColumnType::Timestamp => b.push(11),
        ColumnType::DateTime => b.push(12),
        ColumnType::Date => b.push(13),
        ColumnType::Json => b.push(14),
        ColumnType::Decimal => b.push(15),
        ColumnType::Array(e) => {
            b.push(16);
            b.push(elem_tag(*e));
        }
        ColumnType::TsVector => b.push(17),
    }
}

fn put_naive(b: &mut Vec<u8>, t: chrono::NaiveDateTime) {
    let u = t.and_utc();
    b.extend_from_slice(&u.timestamp().to_be_bytes());
    b.extend_from_slice(&u.timestamp_subsec_nanos().to_be_bytes());
}

/// Appends `v`, tagged.
pub(crate) fn put_value(b: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null(t) => {
            b.push(0);
            put_type(b, t);
        }
        Value::Bool(x) => {
            b.push(1);
            b.push(u8::from(*x));
        }
        Value::I16(x) => {
            b.push(2);
            b.extend_from_slice(&x.to_be_bytes());
        }
        Value::I32(x) => {
            b.push(3);
            b.extend_from_slice(&x.to_be_bytes());
        }
        Value::I64(x) => {
            b.push(4);
            b.extend_from_slice(&x.to_be_bytes());
        }
        Value::F32(x) => {
            b.push(5);
            b.extend_from_slice(&x.to_bits().to_be_bytes());
        }
        Value::F64(x) => {
            b.push(6);
            b.extend_from_slice(&x.to_bits().to_be_bytes());
        }
        Value::Text(s) => {
            b.push(7);
            put_str(b, s.as_bytes());
        }
        Value::Bytes(s) => {
            b.push(8);
            put_str(b, s);
        }
        Value::Uuid(u) => {
            b.push(9);
            b.extend_from_slice(u.as_bytes());
        }
        Value::Timestamp(t) => {
            b.push(10);
            put_naive(b, t.naive_utc());
        }
        Value::DateTime(t) => {
            b.push(11);
            put_naive(b, *t);
        }
        Value::Date(d) => {
            b.push(12);
            b.extend_from_slice(&chrono::Datelike::num_days_from_ce(d).to_be_bytes());
        }
        Value::Json(j) => {
            b.push(13);
            put_str(b, j.to_string().as_bytes());
        }
        Value::Decimal(d) => {
            b.push(14);
            b.extend_from_slice(&d.serialize());
        }
        Value::Array(e, items) => {
            b.push(15);
            b.push(elem_tag(*e));
            put_uvarint(b, items.len() as u64);
            for i in items {
                put_value(b, i);
            }
        }
    }
}

/// A cached result: a version byte, then the rows.
pub(crate) fn encode_rows(rows: &[Row]) -> Vec<u8> {
    let mut b = vec![VERSION];
    put_uvarint(&mut b, rows.len() as u64);
    for r in rows {
        put_uvarint(&mut b, r.len() as u64);
        for v in r {
            put_value(&mut b, v);
        }
    }
    b
}

/// The rows of a cached result; `None` if the bytes are not one.
pub(crate) fn decode_rows(b: &[u8]) -> Option<Vec<Row>> {
    let mut r = Reader { b, at: 0 };
    if r.byte()? != VERSION {
        return None;
    }
    let n = r.len()?;
    let mut rows = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        let cols = r.len()?;
        let mut row = Vec::with_capacity(cols.min(256));
        for _ in 0..cols {
            row.push(r.value(0)?);
        }
        rows.push(row);
    }
    (r.at == b.len()).then_some(rows)
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.b.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(s)
    }

    fn byte(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn arr<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn uvarint(&mut self) -> Option<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let c = self.byte()?;
            n |= u64::from(c & 0x7f) << shift;
            if c & 0x80 == 0 {
                return Some(n);
            }
        }
        None
    }

    /// A count or length, never more than the bytes left could hold.
    fn len(&mut self) -> Option<usize> {
        let n = usize::try_from(self.uvarint()?).ok()?;
        (n <= self.b.len() - self.at).then_some(n)
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let n = self.len()?;
        self.take(n)
    }

    fn naive(&mut self) -> Option<chrono::NaiveDateTime> {
        let secs = i64::from_be_bytes(self.arr()?);
        let nanos = u32::from_be_bytes(self.arr()?);
        Some(chrono::DateTime::from_timestamp(secs, nanos)?.naive_utc())
    }

    fn column_type(&mut self) -> Option<ColumnType> {
        Some(match self.byte()? {
            1 => ColumnType::Bool,
            2 => ColumnType::SmallInt,
            3 => ColumnType::Int,
            4 => ColumnType::BigInt,
            5 => ColumnType::Real,
            6 => ColumnType::Double,
            7 => ColumnType::Text,
            8 => ColumnType::Varchar(u32::try_from(self.uvarint()?).ok()?),
            9 => ColumnType::Bytes,
            10 => ColumnType::Uuid,
            11 => ColumnType::Timestamp,
            12 => ColumnType::DateTime,
            13 => ColumnType::Date,
            14 => ColumnType::Json,
            15 => ColumnType::Decimal,
            16 => ColumnType::Array(elem_of(self.byte()?)?),
            17 => ColumnType::TsVector,
            _ => return None,
        })
    }

    fn value(&mut self, depth: u8) -> Option<Value> {
        Some(match self.byte()? {
            0 => Value::Null(self.column_type()?),
            1 => match self.byte()? {
                0 => Value::Bool(false),
                1 => Value::Bool(true),
                _ => return None,
            },
            2 => Value::I16(i16::from_be_bytes(self.arr()?)),
            3 => Value::I32(i32::from_be_bytes(self.arr()?)),
            4 => Value::I64(i64::from_be_bytes(self.arr()?)),
            5 => Value::F32(f32::from_bits(u32::from_be_bytes(self.arr()?))),
            6 => Value::F64(f64::from_bits(u64::from_be_bytes(self.arr()?))),
            7 => Value::Text(std::str::from_utf8(self.bytes()?).ok()?.to_string()),
            8 => Value::Bytes(self.bytes()?.to_vec()),
            9 => Value::Uuid(uuid::Uuid::from_bytes(self.arr()?)),
            10 => Value::Timestamp(self.naive()?.and_utc()),
            11 => Value::DateTime(self.naive()?),
            12 => Value::Date(chrono::NaiveDate::from_num_days_from_ce_opt(i32::from_be_bytes(
                self.arr()?,
            ))?),
            13 => Value::Json(serde_json::from_slice(self.bytes()?).ok()?),
            14 => Value::Decimal(rust_decimal::Decimal::deserialize(self.arr()?)),
            15 if depth == 0 => {
                let e = elem_of(self.byte()?)?;
                let n = self.len()?;
                let mut items = Vec::with_capacity(n.min(4096));
                for _ in 0..n {
                    items.push(self.value(1)?);
                }
                Value::Array(e, items)
            }
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_value_round_trips_exactly() {
        let t = chrono::DateTime::from_timestamp(1_700_000_000, 123_456_789).unwrap();
        let rows = vec![
            vec![
                Value::Null(ColumnType::Varchar(40)),
                Value::Null(ColumnType::Array(Elem::Uuid)),
                Value::Bool(true),
                Value::I16(-2),
                Value::I32(i32::MIN),
                Value::I64(i64::MAX),
                Value::F32(f32::NAN),
                Value::F64(-0.0),
                Value::Text("héllo".into()),
                Value::Bytes(vec![0, 255]),
                Value::Uuid(uuid::Uuid::from_u128(42)),
            ],
            vec![
                Value::Timestamp(t),
                Value::DateTime(t.naive_utc()),
                Value::Date(chrono::NaiveDate::from_ymd_opt(1969, 12, 31).unwrap()),
                Value::Json(serde_json::json!({"a": [1, null]})),
                Value::Decimal("-12.3400".parse().unwrap()),
                Value::Array(Elem::Text, vec![Value::Text("x".into())]),
            ],
            vec![],
        ];
        let back = decode_rows(&encode_rows(&rows)).unwrap();
        assert_eq!(back.len(), 3);
        for (a, b) in rows.iter().zip(&back) {
            for (x, y) in a.iter().zip(b) {
                match (x, y) {
                    (Value::F32(p), Value::F32(q)) => assert_eq!(p.to_bits(), q.to_bits()),
                    (Value::F64(p), Value::F64(q)) => assert_eq!(p.to_bits(), q.to_bits()),
                    (Value::Decimal(p), Value::Decimal(q)) => assert_eq!(p.to_string(), q.to_string()),
                    _ => assert_eq!(x, y),
                }
            }
        }
    }

    #[test]
    fn damaged_bytes_are_refused() {
        let good = encode_rows(&[vec![Value::Text("abc".into()), Value::I64(1)]]);
        assert!(decode_rows(&good).is_some());
        for cut in 0..good.len() {
            assert!(decode_rows(&good[..cut]).is_none(), "cut at {cut}");
        }
        let mut long = good.clone();
        long.push(0);
        assert!(decode_rows(&long).is_none());
        let mut v = good;
        v[0] = VERSION + 1;
        assert!(decode_rows(&v).is_none());
        // A count far past the bytes left is refused before it allocates.
        assert!(decode_rows(&[VERSION, 0xff, 0xff, 0xff, 0xff, 0x0f]).is_none());
    }
}

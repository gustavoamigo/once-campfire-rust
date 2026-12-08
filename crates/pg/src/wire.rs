//! Between the five values and PostgreSQL's types. Parameters go in text format, which lets the
//! server parse one value into whatever type the statement gave its placeholder, as SQLite's
//! type affinity does. Columns arrive in binary format and are read by their type.

use std::error::Error as StdError;

use bytes::BytesMut;
use tokio_postgres::types::{Format, FromSql as PgFromSql, IsNull, ToSql as PgToSql, Type as PgType, to_sql_checked};

use crate::types::Value;

type BoxError = Box<dyn StdError + Sync + Send>;

/// A parameter on its way to the server.
#[derive(Debug)]
pub(crate) struct Param(pub(crate) Value);

impl PgToSql for Param {
    fn to_sql(&self, ty: &PgType, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        let text = match &self.0 {
            Value::Null => return Ok(IsNull::Yes),
            Value::Integer(i) if *ty == PgType::BOOL => (if *i != 0 { "true" } else { "false" }).to_owned(),
            Value::Integer(i) => i.to_string(),
            Value::Real(r) if r.is_nan() => "NaN".to_owned(),
            Value::Real(r) if r.is_infinite() => (if *r > 0.0 { "Infinity" } else { "-Infinity" }).to_owned(),
            Value::Real(r) => format!("{r:?}"),
            Value::Text(s) if *ty == PgType::BYTEA => hex(s.as_bytes()),
            Value::Text(s) => s.clone(),
            Value::Blob(b) => hex(b),
        };
        out.extend_from_slice(text.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_: &PgType) -> bool {
        true
    }

    fn encode_format(&self, _: &PgType) -> Format {
        Format::Text
    }

    to_sql_checked!();
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + 2 * bytes.len());
    s.push_str("\\x");
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// A column's raw binary value, read by [`decode`].
pub(crate) struct Raw<'a>(Option<&'a [u8]>);

impl<'a> PgFromSql<'a> for Raw<'a> {
    fn from_sql(_: &PgType, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Raw(Some(raw)))
    }

    fn from_sql_null(_: &PgType) -> Result<Self, BoxError> {
        Ok(Raw(None))
    }

    fn accepts(_: &PgType) -> bool {
        true
    }
}

/// Reads a column as SQLite would have stored it: integers and booleans as integers,
/// timestamps and dates as the text Rails writes, JSON as its text.
pub(crate) fn decode(ty: &PgType, raw: Raw<'_>) -> Result<Value, BoxError> {
    let Some(raw) = raw.0 else { return Ok(Value::Null) };
    let value = match *ty {
        PgType::BOOL => Value::Integer(i64::from(<bool as PgFromSql>::from_sql(ty, raw)?)),
        PgType::INT2 => Value::Integer(i64::from(<i16 as PgFromSql>::from_sql(ty, raw)?)),
        PgType::INT4 => Value::Integer(i64::from(<i32 as PgFromSql>::from_sql(ty, raw)?)),
        PgType::INT8 => Value::Integer(<i64 as PgFromSql>::from_sql(ty, raw)?),
        PgType::OID => Value::Integer(i64::from(<u32 as PgFromSql>::from_sql(ty, raw)?)),
        PgType::FLOAT4 => Value::Real(f64::from(<f32 as PgFromSql>::from_sql(ty, raw)?)),
        PgType::FLOAT8 => Value::Real(<f64 as PgFromSql>::from_sql(ty, raw)?),
        PgType::NUMERIC => numeric(raw)?,
        PgType::TEXT | PgType::VARCHAR | PgType::BPCHAR | PgType::NAME | PgType::UNKNOWN | PgType::JSON => {
            Value::Text(std::str::from_utf8(raw)?.to_owned())
        }
        PgType::JSONB => match raw.split_first() {
            Some((1, json)) => Value::Text(std::str::from_utf8(json)?.to_owned()),
            _ => return Err("unsupported jsonb version".into()),
        },
        PgType::BYTEA => Value::Blob(raw.to_vec()),
        PgType::TIMESTAMP | PgType::TIMESTAMPTZ => Value::Text(timestamp(<i64 as PgFromSql>::from_sql(&PgType::INT8, raw)?)?),
        PgType::DATE => Value::Text(date(<i32 as PgFromSql>::from_sql(&PgType::INT4, raw)?)?),
        _ => return Err(format!("no conversion for PostgreSQL type {ty}").into()),
    };
    Ok(value)
}

fn epoch() -> jiff::civil::DateTime {
    jiff::civil::date(2000, 1, 1).at(0, 0, 0, 0)
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]`, as `Timestamp::to_db` writes it (UTC for `timestamptz`, which
/// the connection's `TimeZone=UTC` makes the same instant).
fn timestamp(micros: i64) -> Result<String, BoxError> {
    let t = epoch().checked_add(jiff::SignedDuration::from_micros(micros))?;
    let base = t.strftime("%Y-%m-%d %H:%M:%S").to_string();
    Ok(match t.subsec_nanosecond() / 1000 {
        0 => base,
        us => format!("{base}.{us:06}"),
    })
}

fn date(days: i32) -> Result<String, BoxError> {
    let d = epoch().date().checked_add(jiff::Span::new().days(i64::from(days)))?;
    Ok(d.strftime("%Y-%m-%d").to_string())
}

/// A `numeric` (what `SUM` of integers returns) as an integer when it is whole and fits, else
/// as a real.
fn numeric(raw: &[u8]) -> Result<Value, BoxError> {
    let word = |i: usize| -> Result<i16, BoxError> {
        let b = raw.get(2 * i..2 * i + 2).ok_or("short numeric")?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    };
    let ndigits = usize::try_from(word(0)?)?;
    let weight = i32::from(word(1)?);
    let sign = word(2)? as u16;
    match sign {
        0x0000 | 0x4000 => {}
        0xC000 => return Ok(Value::Real(f64::NAN)),
        0xD000 => return Ok(Value::Real(f64::INFINITY)),
        0xF000 => return Ok(Value::Real(f64::NEG_INFINITY)),
        _ => return Err("invalid numeric sign".into()),
    }
    let mut whole: i128 = 0;
    let mut is_whole = true;
    let mut real = 0f64;
    for i in 0..ndigits {
        let digit = word(4 + i)?;
        let exponent = weight - i32::try_from(i)?;
        real += f64::from(digit) * 10_000f64.powi(exponent);
        if exponent < 0 {
            is_whole &= digit == 0;
        } else {
            let scaled = i128::from(digit).checked_mul(10_000i128.checked_pow(u32::try_from(exponent)?).ok_or("numeric overflow")?);
            whole = scaled.and_then(|s| whole.checked_add(s)).ok_or("numeric overflow")?;
        }
    }
    let negative = sign == 0x4000;
    if is_whole && let Ok(i) = i64::try_from(if negative { -whole } else { whole }) {
        return Ok(Value::Integer(i));
    }
    Ok(Value::Real(if negative { -real } else { real }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_read_as_rails_text() {
        assert_eq!(timestamp(0).unwrap(), "2000-01-01 00:00:00");
        assert_eq!(timestamp(-1).unwrap(), "1999-12-31 23:59:59.999999");
        assert_eq!(timestamp(86_400_000_000 + 123_456).unwrap(), "2000-01-02 00:00:00.123456");
        assert_eq!(date(-1).unwrap(), "1999-12-31");
    }

    #[test]
    fn numerics_read_as_integers_when_whole() {
        // 12345678 = digits [1234, 5678], weight 1
        let raw = [0, 2, 0, 1, 0, 0, 0, 0, 0x04, 0xD2, 0x16, 0x2E];
        assert_eq!(numeric(&raw).unwrap(), Value::Integer(12_345_678));
        // -1.5 = digits [1, 5000], weight 0, dscale 1
        let raw = [0, 2, 0, 0, 0x40, 0, 0, 1, 0, 1, 0x13, 0x88];
        assert_eq!(numeric(&raw).unwrap(), Value::Real(-1.5));
        // 0
        assert_eq!(numeric(&[0, 0, 0, 0, 0, 0, 0, 0]).unwrap(), Value::Integer(0));
    }
}

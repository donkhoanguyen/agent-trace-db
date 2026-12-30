//! Print rows exactly like ClickHouse's TabSeparated format, so answers can be compared.
use anyhow::{Result, bail};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringViewArray, StringViewBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::record_batch::RecordBatch;
use std::io::Write;

pub fn write_header(batch: &datafusion::arrow::datatypes::Schema, out: &mut Vec<u8>) {
    let names: Vec<_> = batch
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    out.extend_from_slice(names.join("\t").as_bytes());
    out.push(b'\n');
}

pub fn write_rows(batch: &RecordBatch, out: &mut Vec<u8>) -> Result<()> {
    write(batch, |_, _, _| false, out)
}

/// Write rows, but let `(column, write)` print the values of one column. NULL stays \\N.
pub fn write_joined(
    batch: &RecordBatch,
    (joined, print): (usize, impl Fn(usize, &mut Vec<u8>)),
    out: &mut Vec<u8>,
) -> Result<()> {
    let nulls = batch.column(joined).clone();
    let special = |column: usize, row: usize, out: &mut Vec<u8>| {
        let ours = column == joined && nulls.is_valid(row);
        if ours {
            print(row, out);
        }
        ours
    };
    write(batch, special, out)
}

/// `special` returns true if it printed the value of this column and row.
fn write(
    batch: &RecordBatch,
    special: impl Fn(usize, usize, &mut Vec<u8>) -> bool,
    out: &mut Vec<u8>,
) -> Result<()> {
    let columns = batch
        .columns()
        .iter()
        .map(simplify)
        .collect::<Result<Vec<_>>>()?;
    for row in 0..batch.num_rows() {
        for (i, column) in columns.iter().enumerate() {
            if i > 0 {
                out.push(b'\t');
            }
            if !special(i, row, out) {
                write_value(column, row, out)?;
            }
        }
        out.push(b'\n');
    }
    Ok(())
}

/// The same texts with every escape in place. Joining escaped texts gives the same
/// bytes as escaping the joined text, because each escape replaces one byte.
pub fn escape(text: StringViewArray) -> StringViewArray {
    let mut out = StringViewBuilder::with_capacity(text.len()).with_fixed_block_size(4 << 20);
    let mut buffer = Vec::new();
    for value in text.iter() {
        buffer.clear();
        write_text(value.unwrap_or_default().as_bytes(), &mut buffer);
        out.append_value(str::from_utf8(&buffer).expect("escapes keep valid text"));
    }
    out.finish()
}

/// About how many bytes of text these rows hold.
pub fn size(batch: &RecordBatch) -> usize {
    let column = |column: &ArrayRef| match column.data_type() {
        DataType::Utf8 => {
            let ends = column.as_string::<i32>().value_offsets();
            (ends[ends.len() - 1] - ends[0]) as usize
        }
        // The low 32 bits of a view hold the length of its text.
        DataType::Utf8View => {
            let views = column.as_string_view().views().iter();
            views.map(|view| *view as u32 as usize).sum()
        }
        _ => 8 * column.len(),
    };
    batch.columns().iter().map(column).sum()
}

/// Reduce the column types to the few that write_value knows.
fn simplify(column: &ArrayRef) -> Result<ArrayRef> {
    let kind = match column.data_type() {
        kind if kind.is_integer() => DataType::Int64,
        DataType::Timestamp(..) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Dictionary(..) => DataType::Utf8View,
        _ => return Ok(column.clone()),
    };
    Ok(cast(column, &kind)?)
}

fn write_value(column: &ArrayRef, row: usize, out: &mut Vec<u8>) -> Result<()> {
    if column.is_null(row) {
        out.extend_from_slice(b"\\N");
        return Ok(());
    }
    match column.data_type() {
        DataType::Utf8View => write_text(column.as_string_view().value(row).as_bytes(), out),
        DataType::Boolean => write!(out, "{}", column.as_boolean().value(row))?,
        DataType::Int64 => write!(out, "{}", column.as_primitive::<Int64Type>().value(row))?,
        DataType::Float64 => match column.as_primitive::<Float64Type>().value(row) {
            x if x.is_nan() => out.extend_from_slice(b"nan"),
            // ClickHouse switches to an exponent for very small and very large numbers.
            x if x != 0.0 && !(1e-6..1e21).contains(&x.abs()) => write!(out, "{x:e}")?,
            x => write!(out, "{x}")?,
        },
        DataType::Timestamp(TimeUnit::Microsecond, None) => write_time(
            column.as_primitive::<TimestampMicrosecondType>().value(row),
            out,
        )?,
        other => bail!("Cannot print {other}"),
    }
    Ok(())
}

/// Write text in blocks. Most blocks need no escape, and the compiler checks a whole
/// block with a few vector instructions.
fn write_text(text: &[u8], out: &mut Vec<u8>) {
    let mut blocks = text.chunks_exact(32);
    for block in &mut blocks {
        // This also catches \x0b, which needs no escape. write_block handles that.
        let special = block.iter().fold(false, |found, b| {
            found | (*b == 0) | (*b == b'\'') | (*b == b'\\') | (b.wrapping_sub(8) < 6)
        });
        match special {
            true => write_block(block, out),
            false => out.extend_from_slice(block),
        }
    }
    write_block(blocks.remainder(), out);
}

fn write_block(text: &[u8], out: &mut Vec<u8>) {
    let mut start = 0;
    for (i, byte) in text.iter().enumerate() {
        let code = match byte {
            b'\x08' => b'b',
            b'\x0c' => b'f',
            b'\r' => b'r',
            b'\n' => b'n',
            b'\t' => b't',
            0 => b'0',
            b'\'' | b'\\' => *byte,
            _ => continue,
        };
        out.extend_from_slice(&text[start..i]);
        out.extend_from_slice(&[b'\\', code]);
        start = i + 1;
    }
    out.extend_from_slice(&text[start..]);
}

/// Turn microseconds since 1970 into a UTC date and time.
fn write_time(micros: i64, out: &mut Vec<u8>) -> Result<()> {
    let (days, rest) = (
        micros.div_euclid(86_400_000_000),
        micros.rem_euclid(86_400_000_000),
    );
    // Count years from March so the leap day comes last.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (seconds, fraction) = (rest / 1_000_000, rest % 1_000_000);
    let (hour, minute, second) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    write!(
        out,
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{fraction:06}"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Float64Array;

    #[test]
    fn dates_match_known_times() {
        for (micros, expected) in [
            (0, "1970-01-01 00:00:00.000000"),
            (951_782_400_000_001, "2000-02-29 00:00:00.000001"),
            (1_769_612_280_123_456, "2026-01-28 14:58:00.123456"),
            (-1, "1969-12-31 23:59:59.999999"),
        ] {
            let mut out = Vec::new();
            write_time(micros, &mut out).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn numbers_match_clickhouse() {
        for (number, expected) in [
            (0.0, "0"),
            (0.25, "0.25"),
            (1e20, "100000000000000000000"),
            (1e21, "1e21"),
            (1e-7, "1e-7"),
            (f64::NAN, "nan"),
            (f64::NEG_INFINITY, "-inf"),
        ] {
            let column: ArrayRef = std::sync::Arc::new(Float64Array::from(vec![number]));
            let mut out = Vec::new();
            write_value(&column, 0, &mut out).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn text_uses_clickhouse_escapes() {
        let mut out = Vec::new();
        write_text("a\tb\n\\ 'é'\0\r\u{8}\u{c}\u{1}".as_bytes(), &mut out);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "a\\tb\\n\\\\ \\'é\\'\\0\\r\\b\\f\u{1}"
        );
    }

    /// Every byte value at every place in and around a block.
    #[test]
    fn long_text_uses_the_same_escapes_as_short_text() {
        for byte in 0..=255u8 {
            for at in 0..70 {
                let mut text = [b'x'; 70];
                text[at] = byte;
                let (mut long, mut short) = (Vec::new(), Vec::new());
                write_text(&text, &mut long);
                write_block(&text, &mut short);
                assert_eq!(long, short);
            }
        }
    }
}

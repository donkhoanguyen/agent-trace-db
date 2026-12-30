//! Two ClickHouse functions that DataFusion lacks. The answers must match exactly.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::common::{Result, ScalarValue, exec_err, utils::SingleRowListArrayBuilder};
use datafusion::logical_expr::{
    Accumulator, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, create_udaf,
};
use datafusion::prelude::SessionContext;
use memchr::memmem::Finder;
use std::sync::Arc;

pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(HasToken::default()));
    let list = DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)));
    ctx.register_udaf(create_udaf(
        "p99_exact",
        vec![DataType::Int64],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(P99::default()))),
        Arc::new(vec![list]),
    ));
}

pub const HAS_TOKEN: &str = "has_token";

/// True if a whole word appears in the text, like ClickHouse's `hasToken`.
/// Only ASCII punctuation, spaces and control characters separate words.
#[derive(Debug, PartialEq, Eq, Hash)]
struct HasToken {
    signature: Signature,
}

impl Default for HasToken {
    fn default() -> Self {
        Self {
            signature: Signature::string(2, Volatility::Immutable),
        }
    }
}

/// ClickHouse only accepts one word without separators or other alphabets.
pub fn is_word(word: &str) -> bool {
    !word.is_empty() && word.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Words that a search can find. A word with a letter outside ASCII is still one word,
/// but nobody can search for it.
pub fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| c.is_ascii() && !c.is_ascii_alphanumeric())
        .filter(|word| is_word(word))
}

fn in_word(byte: Option<&u8>) -> bool {
    byte.is_some_and(|b| b.is_ascii_alphanumeric() || !b.is_ascii())
}

pub fn has_token(text: &[u8], find: &Finder, length: usize) -> bool {
    find.find_iter(text)
        .any(|at| !in_word(text[..at].last()) && !in_word(text.get(at + length)))
}

impl ScalarUDFImpl for HasToken {
    fn name(&self) -> &str {
        HAS_TOKEN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let word = match &args.args[1] {
            ColumnarValue::Scalar(value) => value.try_as_str().flatten().unwrap_or_default(),
            _ => "",
        };
        if !is_word(word) {
            return exec_err!("has_token needs one word made of ASCII letters or digits");
        }
        let find = Finder::new(word);
        let check = |text: Option<&str>| text.map(|t| has_token(t.as_bytes(), &find, word.len()));
        let text = args.args[0].to_array(args.number_rows)?;
        let found: BooleanArray = match text.data_type() {
            DataType::Utf8 => text.as_string::<i32>().iter().map(check).collect(),
            DataType::LargeUtf8 => text.as_string::<i64>().iter().map(check).collect(),
            DataType::Utf8View => text.as_string_view().iter().map(check).collect(),
            other => return exec_err!("has_token cannot search {other}"),
        };
        Ok(ColumnarValue::Array(Arc::new(found)))
    }
}

/// The value at position 0.99 * count after sorting, like `quantileExact(0.99)`.
#[derive(Debug, Default)]
struct P99 {
    values: Vec<i64>,
}

impl Accumulator for P99 {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.values
            .extend(values[0].as_primitive::<Int64Type>().iter().flatten());
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists: &ListArray = states[0].as_list();
        for list in lists.iter().flatten() {
            self.update_batch(&[list])?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = std::mem::take(&mut self.values);
        let values = datafusion::arrow::array::Int64Array::from(values);
        Ok(vec![
            SingleRowListArrayBuilder::new(Arc::new(values)).build_list_scalar(),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Int64(None));
        }
        let at = (0.99 * self.values.len() as f64) as usize;
        Ok(ScalarValue::Int64(Some(
            *self.values.select_nth_unstable(at).1,
        )))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_is_a_whole_word() {
        let find = Finder::new("error");
        for text in [
            "error",
            "an error.",
            "[\"error\"]",
            "errors error",
            "é error",
            "x_error",
        ] {
            assert!(has_token(text.as_bytes(), &find, 5), "{text}");
        }
        for text in ["", "errors", "terror", "Error", "erroré", "1error"] {
            assert!(!has_token(text.as_bytes(), &find, 5), "{text}");
        }
    }

    #[test]
    fn the_index_and_the_search_agree_on_words() {
        let text = "error, x_error1 é1error \"Error\" 東 a-b\ta\u{7f}c erroré 7";
        let found: Vec<_> = words(text).collect();
        assert_eq!(
            found,
            ["error", "x", "error1", "Error", "a", "b", "a", "c", "7"]
        );
        for word in [
            "error", "x", "error1", "Error", "1error", "a", "ab", "c", "7", "77",
        ] {
            let find = Finder::new(word);
            let has = has_token(text.as_bytes(), &find, word.len());
            assert_eq!(has, found.contains(&word), "{word}");
        }
    }

    #[test]
    fn p99_picks_a_real_value() {
        for (count, expected) in [(1, 0), (2, 1), (100, 99), (200, 198), (1000, 990)] {
            let mut p99 = P99 {
                values: (0..count).rev().collect(),
            };
            assert_eq!(p99.evaluate().unwrap(), ScalarValue::Int64(Some(expected)));
        }
        assert_eq!(P99::default().evaluate().unwrap(), ScalarValue::Int64(None));
    }
}

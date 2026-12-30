//! Find the steps that contain whole words, without joining any input.
//!
//! An input is a list of pieces. `split` cuts it only in front of a space, a comma or a
//! closing bracket. These characters separate words, so a word never crosses a cut, and
//! an input contains a word exactly when one of its pieces does.
pub mod index;

use datafusion::arrow::array::{AsArray, BooleanBufferBuilder};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::stats::Precision;
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::datasource::memory::DataSourceExec;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::logical_expr::{Expr, Operator};
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::physical_plan::ExecutionPlan;
use memchr::memmem::Finder;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::functions::{HAS_TOKEN, has_token, is_word};
use crate::storage::file::StoredFile;
use crate::storage::pieces::PieceFile;
use crate::storage::{INPUT, LONG_TEXT, PIECES};
use index::{Entry, Index};

/// A filter that only asks for words in text fields.
#[derive(Debug, PartialEq)]
pub enum Words {
    One { field: String, word: String },
    All(Vec<Words>),
    Any(Vec<Words>),
}

impl Words {
    /// None if any part of the filter needs something else. A missing text gives NULL
    /// instead of false, but AND and OR keep the same rows for both. NOT would not.
    pub fn parse(filter: &Expr) -> Option<Self> {
        match filter {
            Expr::BinaryExpr(both) => {
                let sides = || Some(vec![Self::parse(&both.left)?, Self::parse(&both.right)?]);
                match both.op {
                    Operator::And => sides().map(Self::All),
                    Operator::Or => sides().map(Self::Any),
                    _ => None,
                }
            }
            Expr::ScalarFunction(call) if call.name() == HAS_TOKEN => {
                let [text, Expr::Literal(word, _)] = call.args.as_slice() else {
                    return None;
                };
                let text = match text {
                    Expr::Cast(cast) => &cast.expr,
                    text => text,
                };
                let Expr::Column(column) = text else {
                    return None;
                };
                let (field, word) = (column.name.clone(), word.try_as_str()??.to_owned());
                let known = LONG_TEXT.contains(&field.as_str()) && is_word(&word);
                known.then_some(Self::One { field, word })
            }
            _ => None,
        }
    }
}

/// What a search needs from one part of a store.
#[derive(Debug)]
pub struct Search {
    steps: StoredFile,
    pieces: Arc<PieceFile>,
    index: Option<Index>,
}

impl Search {
    /// A part without a word index still gives the same answers.
    pub fn open(part: &Path, pieces: Arc<PieceFile>) -> Result<Self> {
        let steps = StoredFile::open(&part.join("steps.parquet"))?;
        let index = Index::open(part, steps.rows(), pieces.file.rows())?;
        Ok(Self {
            steps,
            pieces,
            index,
        })
    }

    /// One bit for each step of this part. This reads files and can take a while.
    pub fn find(&self, words: &Words) -> Result<BooleanBuffer> {
        self.rows(words, &mut HashMap::new())
    }

    fn rows(&self, words: &Words, seen: &mut HashMap<String, Entry>) -> Result<BooleanBuffer> {
        let mut join = |parts: &[Words], both: fn(&BooleanBuffer, &BooleanBuffer) -> _| {
            let mut found = self.rows(&parts[0], seen)?;
            for part in &parts[1..] {
                found = both(&found, &self.rows(part, seen)?);
            }
            Ok(found)
        };
        match words {
            Words::All(parts) => join(parts, |a, b| a & b),
            Words::Any(parts) => join(parts, |a, b| a | b),
            Words::One { field, word } => {
                let (file, column) = match field == INPUT {
                    true => (&self.pieces.file, "text"),
                    false => (&self.steps, field.as_str()),
                };
                let found = match &self.index {
                    Some(index) => {
                        if !seen.contains_key(word) {
                            seen.insert(word.clone(), index.find(word)?);
                        }
                        seen[word].rows(field, file.rows())?
                    }
                    None => scan(file, column, word)?,
                };
                match field == INPUT {
                    true => self.steps_with(&found),
                    false => Ok(found),
                }
            }
        }
    }

    /// The steps whose input uses at least one of these pieces.
    fn steps_with(&self, pieces: &BooleanBuffer) -> Result<BooleanBuffer> {
        let metadata = self.steps.metadata();
        let columns = metadata.file_metadata().schema_descr().columns().iter();
        let Some(column) = columns
            .clone()
            .position(|column| column.path().parts()[0] == PIECES)
        else {
            return internal_err!("The steps have no {PIECES} column");
        };
        let (Some(values), Some(places)) = (metadata.column_index(), metadata.offset_index())
        else {
            return internal_err!("The steps have no page index");
        };
        // A run's pieces sit together, so most pages cannot use a rare piece. Skip them.
        let mut work = Vec::new();
        for (i, group) in self.steps.groups().enumerate() {
            let ColumnIndexMetaData::INT64(values) = &values[i][column] else {
                return internal_err!("{PIECES} has no page statistics");
            };
            let pages = places[i][column].page_locations();
            let starts = pages.iter().map(|page| page.first_row_index as usize);
            let ends = starts.clone().skip(1).chain([group.len()]);
            let wanted = starts.zip(ends).enumerate().filter(|(page, _)| {
                let (Some(low), Some(high)) = (values.min_value(*page), values.max_value(*page))
                else {
                    return false;
                };
                let range = pieces.slice(*low as usize, (high - low) as usize + 1);
                range.count_set_bits() > 0
            });
            let rows: Vec<_> = wanted.map(|(_, (start, end))| start..end).collect();
            if !rows.is_empty() {
                work.push((i, group, rows));
            }
        }
        let found = parallel(work.len(), |at| {
            let (i, group, rows) = &work[at];
            let select = RowSelection::from_consecutive_ranges(rows.iter().cloned(), group.len());
            let mut numbers = rows.iter().cloned().flatten();
            let mut found = Vec::new();
            for batch in self
                .steps
                .read(&[PIECES], vec![*i], Some(select), 2048)?
            {
                let batch = batch?;
                let lists = batch.column(0).as_list::<i32>();
                let ids = lists.values().as_primitive::<Int64Type>().values();
                for ends in lists.value_offsets().windows(2) {
                    let row = group.start + numbers.next().expect("a row for each list");
                    let ids = &ids[ends[0] as usize..ends[1] as usize];
                    if ids.iter().any(|id| pieces.value(*id as usize)) {
                        found.push(row);
                    }
                }
            }
            Ok(found)
        })?;
        Ok(bits(self.steps.rows(), found.into_iter().flatten()))
    }

    /// Make a plan that reads steps read only these rows.
    pub fn restrict(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        rows: &BooleanBuffer,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let scan = plan.downcast_ref::<DataSourceExec>();
        let Some(scan) =
            scan.and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        else {
            return internal_err!("Expected a plan that reads the steps file");
        };
        let access = self.steps.groups().map(|group| {
            let part = rows.slice(group.start, group.len());
            match part.count_set_bits() {
                0 => RowGroupAccess::Skip,
                count if count == group.len() => RowGroupAccess::Scan,
                _ => {
                    let ranges = part.set_slices().map(|(start, end)| start..end);
                    let select = RowSelection::from_consecutive_ranges(ranges, group.len());
                    RowGroupAccess::Selection(select)
                }
            }
        });
        let access = ParquetAccessPlan::new(access.collect());
        // The totals in the file still count the rows that we skip.
        let mut totals = scan.statistics().to_inexact();
        totals.num_rows = Precision::Inexact(rows.count_set_bits());
        let groups = scan.file_groups.iter().map(|group| {
            let files = group.iter().map(|file| {
                let mut file = file.clone().with_extension(access.clone());
                file.statistics = Some(Arc::new(totals.clone()));
                file
            });
            FileGroup::new(files.collect())
        });
        let config = FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups.collect())
            .with_statistics(totals.clone())
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }
}

/// Look for the word in every text of one column.
fn scan(file: &StoredFile, column: &str, word: &str) -> Result<BooleanBuffer> {
    let find = Finder::new(word);
    let groups: Vec<_> = file.groups().collect();
    let found = parallel(groups.len(), |i| {
        let (mut row, mut found) = (groups[i].start, Vec::new());
        for batch in file.read(&[column], vec![i], None, 1024)? {
            let text = cast(batch?.column(0), &DataType::Utf8View)?;
            for text in text.as_string_view().iter() {
                if text.is_some_and(|text| has_token(text.as_bytes(), &find, word.len())) {
                    found.push(row);
                }
                row += 1;
            }
        }
        Ok(found)
    })?;
    Ok(bits(file.rows(), found.into_iter().flatten()))
}

fn bits(length: usize, set: impl Iterator<Item = usize>) -> BooleanBuffer {
    let mut out = BooleanBufferBuilder::new(length);
    out.append_n(length, false);
    set.for_each(|i| out.set_bit(i, true));
    out.finish()
}

/// Do each job on the next free core. The results keep the order of the jobs.
fn parallel<T: Send>(jobs: usize, work: impl Fn(usize) -> Result<T> + Sync) -> Result<Vec<T>> {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let next = AtomicUsize::new(0);
    let run = || -> Result<Vec<(usize, T)>> {
        let mut done = Vec::new();
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= jobs {
                return Ok(done);
            }
            done.push((i, work(i)?));
        }
    };
    let mut done = std::thread::scope(|scope| {
        let others: Vec<_> = (1..cores.min(jobs)).map(|_| scope.spawn(&run)).collect();
        let mut done = run()?;
        for other in others {
            done.extend(other.join().expect("a search thread stopped")?);
        }
        Ok::<_, DataFusionError>(done)
    })?;
    done.sort_by_key(|(i, _)| *i);
    Ok(done.into_iter().map(|(_, value)| value).collect())
}

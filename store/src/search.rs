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
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::datasource::memory::DataSourceExec;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::physical_plan::ExecutionPlan;
use memchr::memmem::Finder;
use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use crate::functions::{HAS_TOKEN, has_token, is_word};
use crate::storage::file::StoredFile;

use crate::storage::{Layout, PIECES};
use index::{Entry, Index};

/// A filter that only asks for words in text fields.
#[derive(Debug, PartialEq)]
pub enum Words {
    One { field: String, word: String },
    All(Vec<Words>),
    Any(Vec<Words>),
}

impl Search {
    /// None if any part of the filter needs something else. A missing text gives NULL
    /// instead of false, but AND and OR keep the same rows for both. NOT would not.
    pub fn parse(&self, filter: &Expr) -> Option<Words> {
        match filter {
            Expr::BinaryExpr(both) => {
                let sides = || Some(vec![self.parse(&both.left)?, self.parse(&both.right)?]);
                match both.op {
                    Operator::And => sides().map(Words::All),
                    Operator::Or => sides().map(Words::Any),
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
                let known = self.layout.long_text.contains(&field) && is_word(&word);
                known.then_some(Words::One { field, word })
            }
            _ => None,
        }
    }
}

/// What a search needs from one part of a store.
#[derive(Debug)]
pub struct Search {
    steps: StoredFile,
    pieces: StoredFile,
    layout: Layout,
    index: Option<Index>,
    /// Filled when a search first needs the row group. All of them use about 8 MB for
    /// the 13.2 million piece numbers of the Exgentic steps.
    uses: Vec<OnceLock<Uses>>,
}

impl Search {
    /// A part without a word index still gives the same answers.
    pub fn open(part: &Path, layout: &Layout) -> Result<Self> {
        let steps = StoredFile::open(&part.join("steps.parquet"))?;
        let pieces = StoredFile::open(&part.join("pieces.parquet"))?;
        let index = Index::open(part, steps.rows(), pieces.rows())?;
        let uses = steps.groups().map(|_| OnceLock::new()).collect();
        Ok(Self {
            steps,
            pieces,
            layout: layout.clone(),
            index,
            uses,
        })
    }

    /// One bit for each step of this part. This reads files and can take a while.
    pub fn find(&self, words: &Words, memory: &MemoryReservation) -> Result<BooleanBuffer> {
        // Matching row numbers, bitmaps and prefix counts. The largest list
        // can contain every step or every piece. Reserve before scanning.
        let length = self.steps.rows().max(self.pieces.rows());
        memory.try_grow(length * (2 * size_of::<usize>() + 1))?;
        self.rows(words, &mut HashMap::new(), memory)
    }

    fn rows(
        &self,
        words: &Words,
        seen: &mut HashMap<String, Entry>,
        memory: &MemoryReservation,
    ) -> Result<BooleanBuffer> {
        let mut join = |parts: &[Words], both: fn(&BooleanBuffer, &BooleanBuffer) -> _| {
            let mut found = self.rows(&parts[0], seen, memory)?;
            for part in &parts[1..] {
                found = both(&found, &self.rows(part, seen, memory)?);
            }
            Ok(found)
        };
        match words {
            Words::All(parts) => join(parts, |a, b| a & b),
            Words::Any(parts) => join(parts, |a, b| a | b),
            Words::One { field, word } => {
                let (file, column) = match field == &self.layout.shared {
                    true => (&self.pieces, "text"),
                    false => (&self.steps, field.as_str()),
                };
                let found = match &self.index {
                    Some(index) => {
                        if !seen.contains_key(word) {
                            seen.insert(word.clone(), index.find(word, memory)?);
                        }
                        seen[word].rows(field, file.rows())?
                    }
                    None => scan(file, column, word, memory)?,
                };
                match field == &self.layout.shared {
                    true => self.steps_with(&found, memory),
                    false => Ok(found),
                }
            }
        }
    }

    /// The steps whose input uses at least one of these pieces.
    fn steps_with(
        &self,
        pieces: &BooleanBuffer,
        memory: &MemoryReservation,
    ) -> Result<BooleanBuffer> {
        let count = Counts::new(pieces);
        // A run's pieces sit together, so most groups cannot use a rare piece. Skip them.
        let mut groups = Vec::new();
        for (i, rows) in self.steps.groups().enumerate() {
            let used = self.pieces_in(i)?;
            if used.is_some_and(|used| count.any(used)) {
                groups.push((i, rows));
            }
        }
        let found = parallel(groups.len(), |at| {
            let (i, rows) = &groups[at];
            let uses = match self.uses[*i].get() {
                Some(uses) => uses,
                None => {
                    let uses = Uses::read(&self.steps, *i, memory.new_empty())?;
                    self.uses[*i].get_or_init(|| uses)
                }
            };
            let steps = rows.clone().zip(uses.ends.windows(2));
            let used = steps.filter(|(_, ends)| {
                let ranges = &uses.ranges[ends[0] as usize..ends[1] as usize];
                ranges.iter().any(|range| count.any(range.clone()))
            });
            Ok(used.map(|(row, _)| row).collect::<Vec<_>>())
        })?;
        Ok(bits(self.steps.rows(), found.into_iter().flatten()))
    }

    /// The smallest and largest piece that a row group uses, from its statistics.
    fn pieces_in(&self, group: usize) -> Result<Option<Range<u32>>> {
        let columns = self.steps.metadata().row_group(group).columns();
        let column = columns
            .iter()
            .position(|column| column.column_path().parts()[0] == PIECES);
        let pages = self.steps.metadata().column_index();
        let (Some(column), Some(pages)) = (column, pages) else {
            return internal_err!("The steps have no {PIECES} column with a page index");
        };
        let ColumnIndexMetaData::INT64(pages) = &pages[group][column] else {
            return internal_err!("{PIECES} has no page statistics");
        };
        let low = pages.min_values_iter().flatten().min();
        let high = pages.max_values_iter().flatten().max();
        let (Some(low), Some(high)) = (low, high) else {
            return Ok(None);
        };
        Ok(Some(small(*low)?..small(*high)? + 1))
    }

    /// A part is one file sorted by run. For a single run the reader can prune
    /// all but the matching row groups. Splitting the file across workers would
    /// make each worker open it to find that most have nothing to read.
    pub fn keep_run_together(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        filters: &[Expr],
    ) -> Arc<dyn ExecutionPlan> {
        let is_run = |column: &Expr, value: &Expr| {
            matches!(column, Expr::Column(c) if c.name == self.layout.run)
                && matches!(value, Expr::Literal(_, _))
        };
        let single = filters.iter().any(|filter| {
            matches!(filter, Expr::BinaryExpr(b) if b.op == Operator::Eq
                && (is_run(&b.left, &b.right) || is_run(&b.right, &b.left)))
        });
        if single
            && let Some(source) = plan.downcast_ref::<DataSourceExec>()
            && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
            && scan.file_groups.len() == 1
            && scan.table_partition_cols().is_empty()
        {
            // Keep this one group intact. There are no partition columns, so
            // this makes no claim about hash partitioning.
            let config = FileScanConfigBuilder::from(scan.clone())
                .with_partitioned_by_file_group(true)
                .build();
            return DataSourceExec::from_data_source(config);
        }
        plan
    }

    /// Make a plan that reads only these rows.
    pub fn restrict(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        rows: &BooleanBuffer,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let scan = plan.downcast_ref::<DataSourceExec>();
        let Some(scan) = scan.and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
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

fn small(piece: i64) -> Result<u32> {
    u32::try_from(piece).map_err(|_| exec_datafusion_err!("A part has too many pieces: {piece}"))
}

/// The pieces of each step in one row group. A step usually repeats the pieces of an
/// earlier step and adds a few, so its numbers form a handful of ranges.
#[derive(Debug)]
struct Uses {
    // Release this reservation only when the part leaves the cache.
    _memory: MemoryReservation,
    /// Step N owns the ranges from ends[N] to ends[N + 1].
    ends: Vec<u32>,
    ranges: Vec<Range<u32>>,
}

impl Uses {
    fn read(steps: &StoredFile, group: usize, memory: MemoryReservation) -> Result<Self> {
        let (mut ends, mut ranges) = (vec![0], Vec::<Range<u32>>::new());
        for batch in steps.read(&[PIECES], vec![group], None, 2048)? {
            let batch = batch?;
            let decoded = memory.new_empty();
            decoded.try_grow(batch.get_array_memory_size())?;
            let lists = batch.column(0).as_list::<i32>();
            let ids = lists.values().as_primitive::<Int64Type>().values();
            for bounds in lists.value_offsets().windows(2) {
                let start = ranges.len();
                for id in &ids[bounds[0] as usize..bounds[1] as usize] {
                    let id = small(*id)?;
                    match ranges[start..].last_mut() {
                        Some(last) if last.end == id => last.end += 1,
                        _ => ranges.push(id..id + 1),
                    }
                }
                ends.push(ranges.len() as u32);
            }
            memory.try_resize(
                ends.capacity() * size_of::<u32>() + ranges.capacity() * size_of::<Range<u32>>(),
            )?;
        }
        ranges.shrink_to_fit();
        memory.try_resize(
            ends.capacity() * size_of::<u32>() + ranges.capacity() * size_of::<Range<u32>>(),
        )?;
        Ok(Self {
            ends,
            ranges,
            _memory: memory,
        })
    }
}

/// Answers whether a range of bits has a set bit, at the same cost for any length.
struct Counts {
    /// For each 64 bits: how many bits are set before them, and the bits.
    blocks: Vec<(u32, u64)>,
}

impl Counts {
    fn new(bits: &BooleanBuffer) -> Self {
        let mut before = 0;
        let chunks = bits.bit_chunks();
        let blocks = chunks.iter_padded().chain([0]).map(|block| {
            let entry = (before, block);
            before += block.count_ones();
            entry
        });
        Self {
            blocks: blocks.collect(),
        }
    }

    fn before(&self, bit: u32) -> u32 {
        let (before, block) = self.blocks[bit as usize / 64];
        before + (block & ((1 << (bit % 64)) - 1)).count_ones()
    }

    fn any(&self, range: Range<u32>) -> bool {
        self.before(range.end) > self.before(range.start)
    }
}

/// Look for the word in every text of one column.
fn scan(
    file: &StoredFile,
    column: &str,
    word: &str,
    memory: &MemoryReservation,
) -> Result<BooleanBuffer> {
    let find = Finder::new(word);
    let groups: Vec<_> = file.groups().collect();
    let found = parallel(groups.len(), |i| {
        let (mut row, mut found) = (groups[i].start, Vec::new());
        for batch in file.read(&[column], vec![i], None, 1024)? {
            let batch = batch?;
            let decoded = memory.new_empty();
            decoded.try_grow(batch.get_array_memory_size())?;
            let text = cast(batch.column(0), &DataType::Utf8View)?;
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
        let others: Vec<_> = (1..cores.min(jobs)).map(|_| scope.spawn(run)).collect();
        let mut done = run()?;
        for other in others {
            done.extend(other.join().expect("a search thread stopped")?);
        }
        Ok::<_, DataFusionError>(done)
    })?;
    done.sort_by_key(|(i, _)| *i);
    Ok(done.into_iter().map(|(_, value)| value).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_find_a_set_bit_in_any_range() {
        for length in [1, 63, 64, 65, 200] {
            let set = [0, 5, 62, 63, 64, 130, 199];
            let set: Vec<_> = set.into_iter().filter(|i| *i < length).collect();
            let counts = Counts::new(&bits(length, set.iter().copied()));
            for start in 0..=length {
                for end in start..=length {
                    let expected = set.iter().any(|i| (start..end).contains(i));
                    assert_eq!(counts.any(start as u32..end as u32), expected);
                }
            }
        }
    }
}

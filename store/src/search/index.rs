//! A sorted list of every word in one part, with the numbers of the texts that use it.
//!
//! `words.parquet` has one row per word and one column per text field. A value holds the
//! numbers of the pieces (for the input) or steps (for other fields) that contain the
//! word. It stores the gaps between the numbers, seven bits per byte.
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, RecordBatch, StringBuilder,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Result, exec_datafusion_err, internal_err};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::basic::{Compression, Encoding, ZstdLevel};
use datafusion::parquet::file::metadata::KeyValue;
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::schema::types::ColumnPath;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::{bits, parallel};
use crate::functions;
use crate::storage::Layout;
use crate::storage::file::StoredFile;

const FILE: &str = "words.parquet";
/// The file records how many steps and pieces it covers.
const COVERS: &str = "tracestore.covers";
/// A search decodes one page of words. Small pages make it faster and the file larger.
const PAGE_ROWS: usize = 1024;

#[derive(Debug)]
pub struct Index {
    file: StoredFile,
}

/// The texts that contain one word. None if no text does.
pub struct Entry(Option<RecordBatch>);

impl Index {
    /// None if this part has no word index.
    pub fn open(part: &Path, steps: usize, pieces: usize) -> Result<Option<Self>> {
        let path = part.join(FILE);
        if !path.exists() {
            return Ok(None);
        }
        let file = StoredFile::open(&path)?;
        let notes = file.metadata().file_metadata().key_value_metadata();
        let covers = notes.and_then(|notes| notes.iter().find(|note| note.key == COVERS));
        if covers.and_then(|note| note.value.clone()) != Some(format!("{steps} {pieces}")) {
            return Err(exec_datafusion_err!(
                "{} belongs to other data. Delete it and run `tracestore index`",
                path.display()
            ));
        }
        Ok(Some(Self { file }))
    }

    pub fn find(&self, word: &str, memory: &MemoryReservation) -> Result<Entry> {
        let metadata = self.file.metadata();
        let (Some(values), Some(places)) = (metadata.column_index(), metadata.offset_index())
        else {
            return internal_err!("{FILE} has no page index");
        };
        for (i, group) in self.file.groups().enumerate() {
            let ColumnIndexMetaData::BYTE_ARRAY(bounds) = &values[i][0] else {
                return internal_err!("{FILE} has no page statistics");
            };
            // Words are sorted and appear once. A bound can be shorter than its word, so
            // more than one page can match.
            let pages = places[i][0].page_locations();
            let starts = pages.iter().map(|page| page.first_row_index as usize);
            let ends = starts.clone().skip(1).chain([group.len()]);
            let rows: Vec<_> = starts
                .zip(ends)
                .enumerate()
                .filter(|(page, _)| {
                    bounds
                        .min_value(*page)
                        .is_some_and(|low| low <= word.as_bytes())
                        && bounds
                            .max_value(*page)
                            .is_some_and(|high| high >= word.as_bytes())
                })
                .map(|(_, (start, end))| start..end)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let select = RowSelection::from_consecutive_ranges(rows.into_iter(), group.len());
            let schema = metadata.file_metadata().schema_descr();
            let names: Vec<_> = schema.columns().iter().map(|c| c.name()).collect();
            for batch in self.file.read(&names, vec![i], Some(select), PAGE_ROWS)? {
                let batch = batch?;
                let words = batch.column(0).as_string::<i32>();
                if let Some(at) = words.iter().position(|found| found == Some(word)) {
                    // A slice keeps all the buffers of its page alive.
                    memory.try_grow(batch.get_array_memory_size())?;
                    return Ok(Entry(Some(batch.slice(at, 1))));
                }
            }
        }
        Ok(Entry(None))
    }
}

impl Entry {
    /// One bit for each text of this field. `length` is the number of texts.
    pub fn rows(&self, field: &str, length: usize) -> Result<BooleanBuffer> {
        let Some(row) = &self.0 else {
            return Ok(BooleanBuffer::new_unset(length));
        };
        let Some(column) = row.column_by_name(field) else {
            return internal_err!("{FILE} does not cover {field}");
        };
        let column: &BinaryArray = column.as_binary();
        let mut rest: &[u8] = match column.is_valid(0) {
            true => column.value(0),
            false => &[],
        };
        let mut numbers = Vec::new();
        let mut last = 0;
        while !rest.is_empty() {
            last += read_number(&mut rest)?;
            if last >= length {
                return internal_err!("{FILE} names text {last} of {length}");
            }
            numbers.push(last);
        }
        Ok(bits(length, numbers.into_iter()))
    }
}

fn write_number(mut number: usize, out: &mut Vec<u8>) {
    while number >= 0x80 {
        out.push(number as u8 | 0x80);
        number >>= 7;
    }
    out.push(number as u8);
}

fn read_number(from: &mut impl Read) -> Result<usize> {
    let (mut number, mut shift, mut byte) = (0, 0, [0]);
    loop {
        from.read_exact(&mut byte)?;
        number |= usize::from(byte[0] & 0x7f) << shift;
        if byte[0] < 0x80 {
            return Ok(number);
        }
        shift += 7;
    }
}

/// The numbers of the texts that contain one word, in rising order.
#[derive(Default)]
struct Uses {
    first: usize,
    last: usize,
    /// The gaps after the first number.
    gaps: Vec<u8>,
}

/// Collect the words of one row group.
fn collect(file: &StoredFile, column: &str, group: usize) -> Result<HashMap<Box<str>, Uses>> {
    let mut number = file.groups().nth(group).expect("a row group").start;
    let mut found: HashMap<Box<str>, Uses> = HashMap::new();
    for batch in file.read(&[column], vec![group], None, 1024)? {
        let text = cast(batch?.column(0), &DataType::Utf8View)?;
        for text in text.as_string_view().iter() {
            for word in functions::words(text.unwrap_or_default()) {
                match found.get_mut(word) {
                    Some(uses) if uses.last == number => {}
                    Some(uses) => {
                        write_number(number - uses.last, &mut uses.gaps);
                        uses.last = number;
                    }
                    None => {
                        let uses = Uses {
                            first: number,
                            last: number,
                            gaps: Vec::new(),
                        };
                        found.insert(word.into(), uses);
                    }
                }
            }
            number += 1;
        }
    }
    Ok(found)
}

/// Part of the temporary file: the sorted words of one row group.
struct Section<'a> {
    file: &'a File,
    at: u64,
    end: u64,
}

impl Read for Section<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let length = out.len().min((self.end - self.at) as usize);
        let count = self.file.read_at(&mut out[..length], self.at)?;
        self.at += count as u64;
        Ok(count)
    }
}

/// The next word of a section, or None at its end.
fn next_word(from: &mut BufReader<Section>) -> Result<Option<(Vec<u8>, Uses)>> {
    let length = read_number(from)?;
    if length == 0 {
        return Ok(None);
    }
    let mut word = vec![0; length];
    from.read_exact(&mut word)?;
    let (first, last) = (read_number(from)?, read_number(from)?);
    let mut gaps = vec![0; read_number(from)?];
    from.read_exact(&mut gaps)?;
    Ok(Some((word, Uses { first, last, gaps })))
}

fn sections(
    jobs: &[(&StoredFile, usize, &str, usize)],
    out: &File,
) -> Result<Vec<(usize, u64, u64)>> {
    let end = Mutex::new(0u64);
    parallel(jobs.len(), |i| {
        let (file, field, column, group) = jobs[i];
        let mut words: Vec<_> = collect(file, column, group)?.into_iter().collect();
        words.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut bytes = Vec::new();
        for (word, uses) in words {
            write_number(word.len(), &mut bytes);
            bytes.extend_from_slice(word.as_bytes());
            write_number(uses.first, &mut bytes);
            write_number(uses.last, &mut bytes);
            write_number(uses.gaps.len(), &mut bytes);
            bytes.extend_from_slice(&uses.gaps);
        }
        bytes.push(0);
        let mut end = end.lock().expect("no writer stopped");
        let start = *end;
        out.write_all_at(&bytes, start)?;
        *end += bytes.len() as u64;
        Ok((field, start, *end))
    })
}

/// Index a finished part. Memory use depends on the largest row group, not on the part:
/// sort the words of each row group, keep them in a temporary file, then merge them.
pub fn build(part: &Path, layout: &Layout) -> Result<()> {
    let steps = StoredFile::open(&part.join("steps.parquet"))?;
    let pieces = StoredFile::open(&part.join("pieces.parquet"))?;
    let schema = steps.metadata().file_metadata().schema_descr();
    let has = |name: &str| schema.columns().iter().any(|column| column.name() == name);
    let fields: Vec<_> = layout
        .long_text
        .iter()
        .map(String::as_str)
        .filter(|name| *name == layout.shared || has(name))
        .collect();
    let mut jobs = Vec::new();
    for (i, field) in fields.iter().enumerate() {
        let (file, column) = match *field == layout.shared {
            true => (&pieces, "text"),
            false => (&steps, *field),
        };
        jobs.extend((0..file.groups().count()).map(|group| (file, i, column, group)));
    }

    // Remove the name at once, so the space comes back even after a crash.
    let path = part.join("words.temporary");
    let temporary = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    fs::remove_file(&path)?;
    let sections = sections(&jobs, &temporary)?;

    let partial = part.join("words.partial");
    let columns = fields
        .iter()
        .map(|name| Field::new(*name, DataType::Binary, true));
    let columns = [Field::new("word", DataType::Utf8, false)]
        .into_iter()
        .chain(columns);
    let schema = Arc::new(Schema::new(columns.collect::<Vec<_>>()));
    let covers = format!("{} {}", steps.rows(), pieces.rows());
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::DELTA_LENGTH_BYTE_ARRAY)
        .set_column_encoding(ColumnPath::from("word"), Encoding::DELTA_BYTE_ARRAY)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_column_statistics_enabled(ColumnPath::from("word"), EnabledStatistics::Page)
        .set_write_batch_size(128)
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_key_value_metadata(Some(vec![KeyValue::new(COVERS.to_owned(), covers)]))
        .build();
    let mut out = ArrowWriter::try_new(File::create(&partial)?, schema.clone(), Some(props))?;

    // The heap gives the smallest word first. For one word it gives the sections in
    // order, so the numbers of each field keep rising.
    let mut heap = BinaryHeap::new();
    let mut readers = Vec::new();
    for (i, (_, at, end)) in sections.iter().enumerate() {
        let (at, end) = (*at, *end);
        let file = &temporary;
        let mut reader = BufReader::with_capacity(256 << 10, Section { file, at, end });
        if let Some((word, uses)) = next_word(&mut reader)? {
            heap.push(Reverse((word, i)));
            readers.push((reader, uses));
        } else {
            readers.push((reader, Uses::default()));
        }
    }
    let mut words = StringBuilder::new();
    let mut lists: Vec<_> = fields.iter().map(|_| BinaryBuilder::new()).collect();
    let mut current: Vec<(usize, Vec<u8>)> = vec![(0, Vec::new()); fields.len()];
    let mut size = 0;
    while let Some(Reverse((word, i))) = heap.pop() {
        let (reader, uses) = &mut readers[i];
        let (last, gaps) = &mut current[sections[i].0];
        write_number(uses.first - *last, gaps);
        gaps.extend_from_slice(&uses.gaps);
        *last = uses.last;
        if let Some((word, next)) = next_word(reader)? {
            *uses = next;
            heap.push(Reverse((word, i)));
        }
        if heap.peek().is_some_and(|Reverse((next, _))| *next == word) {
            continue;
        }
        words.append_value(str::from_utf8(&word).expect("words are ASCII"));
        for ((last, gaps), list) in current.iter_mut().zip(&mut lists) {
            size += gaps.len();
            match gaps.is_empty() {
                true => list.append_null(),
                false => list.append_value(&gaps),
            }
            *last = 0;
            gaps.clear();
        }
        if size > 8 << 20 || words.values_slice().len() > 1 << 20 || heap.is_empty() {
            let mut columns: Vec<ArrayRef> = vec![Arc::new(words.finish())];
            columns.extend(
                lists
                    .iter_mut()
                    .map(|list| Arc::new(list.finish()) as ArrayRef),
            );
            out.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
            size = 0;
        }
    }
    let mut file = out.into_inner()?;
    file.flush()?;
    fs::rename(&partial, part.join(FILE))?;
    Ok(())
}

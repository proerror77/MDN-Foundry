//! Encode and independently scan one bounded page of an authorized input snapshot.
//! The runtime owns authorization, source and file hashes, atomic publication and cleanup.

use std::{
    collections::BTreeMap,
    error::Error,
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    sync::Arc,
};

use datafusion::{
    arrow::{
        compute::cast,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    parquet::{
        arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
        basic::Compression,
        file::properties::WriterProperties,
    },
    prelude::{ParquetReadOptions, SessionConfig, SessionContext},
    scalar::ScalarValue,
};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize, de::Error as _};
use serde_json::{Value, value::RawValue};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const MAX_ROWS: usize = 100;
const MAX_ROW_BYTES: usize = 64 * 1024;
const MAX_JSONL_BYTES: usize = MAX_ROWS * MAX_ROW_BYTES;
const MAX_BLOCK_BYTES: usize = 2 * MAX_JSONL_BYTES + 1024 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Block {
    section: Section,
    section_index: usize,
    block_index: usize,
    rows: usize,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum Section {
    Object {
        #[serde(rename = "type")]
        name: String,
        columns: Vec<Column>,
    },
    Link {
        #[serde(rename = "type")]
        name: String,
        from: String,
        to: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    kind: ScalarType,
    nullable: bool,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum ScalarType {
    String,
    Boolean,
    Integer,
    Number,
}

impl ScalarType {
    fn arrow(self) -> DataType {
        match self {
            Self::String => DataType::Utf8,
            Self::Boolean => DataType::Boolean,
            Self::Integer => DataType::Int64,
            Self::Number => DataType::Float64,
        }
    }

    fn parse(self, raw: &RawValue) -> Result<ScalarValue> {
        let value = raw.get();
        if value == "null" {
            return Ok(ScalarValue::try_from(&self.arrow())?);
        }
        Ok(match self {
            Self::String => ScalarValue::Utf8(Some(serde_json::from_str(value)?)),
            Self::Boolean => ScalarValue::Boolean(Some(serde_json::from_str(value)?)),
            Self::Integer | Self::Number => {
                if !value.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
                    return Err("property requires a JSON number".into());
                }
                let source = decimal_parts(value)?;
                if matches!(self, Self::Integer) {
                    let padding = usize::try_from(source.2)?;
                    if source.1.len().saturating_add(padding) > 19 {
                        return Err("integer is outside Int64".into());
                    }
                    let sign = if source.0 { "-" } else { "" };
                    let integer = format!("{sign}{}{}", source.1, "0".repeat(padding)).parse()?;
                    ScalarValue::Int64(Some(integer))
                } else {
                    let number: f64 = value.parse()?;
                    if !number.is_finite()
                        || source != decimal_parts(&serde_json::to_string(&number)?)?
                    {
                        return Err("number does not round-trip through Float64".into());
                    }
                    ScalarValue::Float64(Some(number))
                }
            }
        })
    }
}

// Compare decimal value and scale without converting the source through JS or f64.
fn decimal_parts(value: &str) -> Result<(bool, String, i32)> {
    let negative = value.starts_with('-');
    let value = value.strip_prefix('-').unwrap_or(value);
    let (mantissa, exponent) = match value.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>()?),
        None => (value, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    let normalized = significant.trim_end_matches('0');
    if normalized.is_empty() {
        return Ok((false, "0".into(), 0));
    }
    let exponent = exponent
        .checked_sub(i32::try_from(fraction.len())?)
        .and_then(|exponent| exponent.checked_add((significant.len() - normalized.len()) as i32))
        .ok_or("decimal exponent out of range")?;
    Ok((negative, normalized.into(), exponent))
}

fn ontology_name(name: &str) -> bool {
    name.len() <= 80
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

impl Block {
    fn schema(&self) -> Result<Arc<Schema>> {
        if !(1..=MAX_ROWS).contains(&self.rows)
            || self.section_index >= 32
            || self.block_index >= 1024
        {
            return Err("block bounds exceeded".into());
        }
        let mut fields = vec![Field::new("_row", DataType::UInt32, false)];
        match &self.section {
            Section::Object { name, columns } => {
                if !ontology_name(name)
                    || columns.len() > 30
                    || columns
                        .iter()
                        .any(|column| !column.nullable || !ontology_name(&column.name))
                    || columns.windows(2).any(|pair| pair[0].name >= pair[1].name)
                {
                    return Err("invalid object section".into());
                }
                fields.extend([
                    Field::new("id", DataType::Utf8, false),
                    Field::new("revision", DataType::Int64, false),
                ]);
                fields.extend(columns.iter().map(|column| {
                    Field::new(
                        format!("property.{}", column.name),
                        column.kind.arrow(),
                        true,
                    )
                }));
            }
            Section::Link { name, from, to } => {
                if ![name, from, to].into_iter().all(|name| ontology_name(name)) {
                    return Err("invalid link section".into());
                }
                fields.extend([
                    Field::new("fromId", DataType::Utf8, false),
                    Field::new("toId", DataType::Utf8, false),
                ]);
            }
        }
        // A single key gives deterministic Arrow schema metadata encoding.
        let metadata = std::collections::HashMap::from([(
            "foundry.input.parquet.v1".into(),
            serde_json::to_string(self)?,
        )]);
        Ok(Arc::new(Schema::new_with_metadata(fields, metadata)))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectRow {
    id: String,
    revision: String,
    #[serde(deserialize_with = "properties")]
    properties: BTreeMap<String, Box<RawValue>>,
}

fn properties<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> std::result::Result<BTreeMap<String, Box<RawValue>>, D::Error> {
    struct UniqueProperties;
    impl<'de> serde::de::Visitor<'de> for UniqueProperties {
        type Value = BTreeMap<String, Box<RawValue>>;

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object with unique property names")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut cells = BTreeMap::new();
            while let Some((key, value)) = map.next_entry()? {
                if cells.insert(key, value).is_some() || cells.len() > 30 {
                    return Err(M::Error::custom("duplicate or excess properties"));
                }
            }
            Ok(cells)
        }
    }
    de.deserialize_map(UniqueProperties)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LinkRow {
    from_id: String,
    to_id: String,
}

fn bounded_file(path: &str, max: usize) -> Result<File> {
    let file = File::open(path)?;
    let stat = file.metadata()?;
    if !stat.is_file() || stat.len() > max as u64 {
        return Err("block file exceeds its bound".into());
    }
    Ok(file)
}

fn bounded_bytes(path: &str, max: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bounded_file(path, max)?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err("block file exceeds its bound".into());
    }
    Ok(bytes)
}

fn source_batch(block: &Block, schema: Arc<Schema>, source: &str) -> Result<RecordBatch> {
    let source = bounded_bytes(source, MAX_JSONL_BYTES)?;
    let lines = source
        .strip_suffix(b"\n")
        .ok_or("source JSONL needs a final newline")?;
    let mut values = vec![Vec::with_capacity(block.rows); schema.fields().len()];
    for (index, line) in lines.split(|byte| *byte == b'\n').enumerate() {
        if index >= block.rows || line.len() >= MAX_ROW_BYTES {
            return Err("source JSONL exceeds row bounds".into());
        }
        values[0].push(ScalarValue::UInt32(Some(index as u32)));
        match &block.section {
            Section::Object { columns, .. } => {
                let row: ObjectRow = serde_json::from_slice(line)?;
                if row.properties.len() != columns.len() {
                    return Err("source property count differs".into());
                }
                values[1].push(ScalarValue::Utf8(Some(row.id)));
                values[2].push(ScalarValue::Int64(Some(row.revision.parse()?)));
                for (index, column) in columns.iter().enumerate() {
                    let raw = row
                        .properties
                        .get(&column.name)
                        .ok_or("source property is missing")?;
                    values[index + 3].push(column.kind.parse(raw)?);
                }
            }
            Section::Link { .. } => {
                let row: LinkRow = serde_json::from_slice(line)?;
                values[1].push(ScalarValue::Utf8(Some(row.from_id)));
                values[2].push(ScalarValue::Utf8(Some(row.to_id)));
            }
        }
    }
    if values[0].len() != block.rows {
        return Err("source row count differs".into());
    }
    let arrays = values
        .into_iter()
        .map(ScalarValue::iter_to_array)
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema, arrays)?)
}

struct BoundedWriter {
    file: File,
    remaining: usize,
}

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(std::io::Error::other("Parquet block exceeds byte bound"));
        }
        let written = self.file.write(bytes)?;
        self.remaining -= written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

fn write_block(path: &str, batch: &RecordBatch) -> Result<()> {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let file = BoundedWriter {
        file,
        remaining: MAX_BLOCK_BYTES,
    };
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

fn json_cell(value: ScalarValue) -> Result<Value> {
    Ok(match value {
        value if value.is_null() => Value::Null,
        ScalarValue::UInt32(Some(value)) => value.into(),
        ScalarValue::Int64(Some(value)) => value.into(),
        ScalarValue::Utf8(Some(value)) => value.into(),
        ScalarValue::Boolean(Some(value)) => value.into(),
        ScalarValue::Float64(Some(value)) if value.is_finite() => value.into(),
        _ => return Err("unexpected Parquet cell type or value".into()),
    })
}

async fn verify_block(
    path: &str,
    schema: Arc<Schema>,
    rows: usize,
    expected: Option<&RecordBatch>,
) -> Result<()> {
    let footer = ParquetRecordBatchReaderBuilder::try_new(bounded_file(path, MAX_BLOCK_BYTES)?)?;
    let groups = footer.metadata().row_groups();
    if footer.schema().as_ref() != schema.as_ref()
        || groups.len() != 1
        || footer.metadata().file_metadata().num_rows() != rows as i64
        || groups[0].num_rows() != rows as i64
        || !(0..=MAX_BLOCK_BYTES as i64).contains(&groups[0].total_byte_size())
        || groups[0]
            .columns()
            .iter()
            .any(|column| column.compression() != Compression::UNCOMPRESSED)
    {
        return Err("Parquet schema, counts or row group bounds differ".into());
    }
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(MAX_ROWS),
    );
    let mut stream = ctx
        .read_parquet(path, ParquetReadOptions::default())
        .await?
        .execute_stream()
        .await?;
    let mut offset = 0;
    let mut output = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if offset + batch.num_rows() > rows || batch.num_columns() != schema.fields().len() {
            return Err("DataFusion block dimensions differ".into());
        }
        // DataFusion may return Utf8View; check the names/types before casting to canonical Utf8.
        let inferred = batch.schema();
        let columns = inferred
            .fields()
            .iter()
            .zip(schema.fields())
            .zip(batch.columns())
            .map(|((actual, target), array)| {
                if actual.name() != target.name()
                    || (actual.data_type() != target.data_type()
                        && !(target.data_type() == &DataType::Utf8
                            && actual.data_type() == &DataType::Utf8View))
                {
                    return Err("DataFusion column differs".into());
                }
                Ok(cast(array, target.data_type())?)
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        if expected.is_some_and(|expected| batch != expected.slice(offset, batch.num_rows())) {
            return Err("DataFusion values differ from the authorized page".into());
        }
        for index in 0..batch.num_rows() {
            let ordinal = ScalarValue::try_from_array(batch.column(0), index)?;
            if ordinal != ScalarValue::UInt32(Some(offset as u32)) {
                return Err("DataFusion row order differs".into());
            }
            let values = batch
                .columns()
                .iter()
                .map(|column| json_cell(ScalarValue::try_from_array(column, index)?))
                .collect::<Result<Vec<_>>>()?;
            serde_json::to_writer(&mut output, &values)?;
            output.push(b'\n');
            if output.len() > MAX_BLOCK_BYTES {
                return Err("DataFusion readback exceeds byte bound".into());
            }
            offset += 1;
        }
    }
    if offset != rows {
        return Err("DataFusion row count differs".into());
    }
    std::io::stdout().lock().write_all(&output)?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if run().await.is_err() {
        // CLI arguments and database rows are private. Keep them out of error logs.
        eprintln!("input snapshot Parquet validation failed");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (spec, parquet, source) = match args.as_slice() {
        [mode, spec, parquet, source] if mode == "write" => (spec, parquet, Some(source)),
        [mode, spec, parquet] if mode == "read" => (spec, parquet, None),
        _ => {
            return Err("expected write <spec> <parquet> <source> or read <spec> <parquet>".into());
        }
    };
    let block: Block = serde_json::from_slice(&bounded_bytes(spec, 16 * 1024)?)?;
    let schema = block.schema()?;
    let expected = if let Some(source) = source {
        let batch = source_batch(&block, schema.clone(), source)?;
        write_block(parquet, &batch)?;
        Some(batch)
    } else {
        None
    };
    verify_block(parquet, schema, block.rows, expected.as_ref()).await
}

use std::{
    error::Error,
    sync::{Mutex, atomic::AtomicBool},
};

use arrow_ipc::reader::StreamReader;
use duckdb::{
    Connection,
    arrow::array::RecordBatch as DuckDBRecordBatch,
    core::DataChunkHandle,
    vtab::{BindInfo, InitInfo, TableFunctionInfo, VTab},
};
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_plugin_polars::values::NuDataFrame;
use nu_protocol::{LabeledError, PipelineData, Signature, Span, Spanned};
use polars_core::{
    prelude::CompatLevel,
    utils::arrow::io::ipc::write::{StreamWriter, WriteOptions},
    utils::arrow::record_batch::RecordBatch as PolarsRecordBatch,
};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
    DuckDB,
    duckdb::constants::{self, flags},
};

pub struct IntoDuckDB;

impl IntoDuckDB {
    pub(crate) fn run_impl(
        &self,
        plugin: &DuckDB,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let _ = tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
            .with(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();

        let ctrlc = engine.signals();

        let db_path = call.opt::<Spanned<String>>(0)?;
        let table = call
            .get_flag::<Spanned<String>>(flags::table::NAME)?
            .expect("--table requires a string");

        let input_span = input.span();

        let df = NuDataFrame::try_from_iter(&plugin.polars, input.into_iter(), None)?.to_polars();

        let db = match &db_path {
            None => Connection::open_in_memory(),
            Some(path) => Connection::open(&path.item),
        }
        .map_err(|err| {
            LabeledError::new("open failed").with_label(
                err.to_string(),
                db_path.map(|path| path.span).unwrap_or(Span::unknown()),
            )
        })?;

        let mut buf = Vec::<u8>::new();

        for batch in df.iter_chunks(CompatLevel::oldest(), false) {
            if ctrlc.interrupted() {
                break;
            }

            let ddb_batch = polars_to_duckdb(&batch, &mut buf)?;
            const FUNC_NAME: &str = "polars_batch";

            db.register_table_function_with_extra_info::<TempArrowVTab, DuckDBRecordBatch>(
                FUNC_NAME, &ddb_batch,
            )
            .map_err(|err| {
                LabeledError::new("error registering function")
                    .with_label(err.to_string(), table.span)
            })?;

            db.execute(
                &format!(
                    "CREATE OR REPLACE TABLE `{}` AS SELECT * FROM {}();",
                    &table, FUNC_NAME
                ),
                [],
            )
            .map_err(|err| {
                LabeledError::new("error writing table")
                    .with_label(err.to_string(), input_span.unwrap_or(Span::unknown()))
            })?;
        }

        if ctrlc.interrupted() {
            return Err(LabeledError::new("interrupted")
                .with_label("received interrupt signal", Span::unknown()));
        }

        Ok(PipelineData::Empty)
    }
}

fn polars_to_duckdb(
    batch: &PolarsRecordBatch,
    buf: &mut Vec<u8>,
) -> Result<DuckDBRecordBatch, LabeledError> {
    let mut polars_writer = StreamWriter::new(&mut *buf, WriteOptions::default());

    polars_writer.start(batch.schema(), None).map_err(|err| {
        LabeledError::new("error starting stream").with_label(err.to_string(), Span::unknown())
    })?;

    polars_writer.write(batch, None).map_err(|err| {
        LabeledError::new("error starting stream").with_label(err.to_string(), Span::unknown())
    })?;

    polars_writer.finish().map_err(|err| {
        LabeledError::new("error finishing record batch")
            .with_label(err.to_string(), Span::unknown())
    })?;

    let mut ddb_reader = StreamReader::try_new(buf.as_slice(), None).map_err(|err| {
        LabeledError::new("reader error").with_label(err.to_string(), Span::unknown())
    })?;

    ddb_reader
        .next()
        .ok_or_else(|| {
            LabeledError::new("unexpected end of stream").with_label(
                "read nothing from steam just after writing",
                Span::unknown(),
            )
        })?
        .map_err(|err| {
            LabeledError::new("error reading batch").with_label(err.to_string(), Span::unknown())
        })
}

struct TempArrowVTab {}

struct TempArrowInitData {
    done: AtomicBool,
}

struct TempArrowBindData {
    batch: Mutex<DuckDBRecordBatch>,
}

impl VTab for TempArrowVTab {
    type InitData = TempArrowInitData;
    type BindData = TempArrowBindData;

    fn bind(bind: &BindInfo) -> duckdb::Result<Self::BindData, Box<dyn Error>> {
        let batch: *const DuckDBRecordBatch = bind.get_extra_info();

        unsafe {
            let schema = batch.as_ref().ok_or(duckdb::Error::InvalidQuery)?.schema();

            for f in schema.fields() {
                let name = f.name();
                let data_type = f.data_type();
                let logical_type = duckdb::vtab::to_duckdb_logical_type(data_type)?;
                bind.add_result_column(name, logical_type);
            }

            // cloning is safe, as the underlying buffer is under an Arc
            Ok(TempArrowBindData {
                batch: Mutex::new((*batch).clone()),
            })
        }
    }

    fn init(_: &InitInfo) -> duckdb::Result<Self::InitData, Box<dyn Error>> {
        Ok(TempArrowInitData {
            done: AtomicBool::new(false),
        })
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> duckdb::Result<(), Box<dyn Error>> {
        let init_info = func.get_init_data();
        let bind_info = func.get_bind_data();

        if init_info.done.load(std::sync::atomic::Ordering::Relaxed) {
            output.set_len(0);
        } else {
            let rb = bind_info.batch.lock().unwrap();

            duckdb::vtab::record_batch_to_duckdb_data_chunk(&rb, output)?;

            init_info
                .done
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(())
    }
}

impl PluginCommand for IntoDuckDB {
    type Plugin = DuckDB;

    fn run(
        &self,
        plugin: &Self::Plugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        self.run_impl(plugin, engine, call, input)
    }

    fn name(&self) -> &str {
        constants::commands::INTO_DUCKDB
    }

    fn description(&self) -> &str {
        "Convert Nushell data into DuckDB databases"
    }

    fn signature(&self) -> nu_protocol::Signature {
        Signature::build(self.name())
            .optional(flags::path::NAME, flags::path::SHAPE, flags::path::DESC)
            .required_named(
                flags::table::NAME,
                flags::table::SHAPE,
                flags::table::DESC,
                flags::table::SHORT,
            )
    }

    fn examples(&'_ self) -> Vec<nu_protocol::Example<'_>> {
        vec![
            // Example {
            //     example: "dns query google.com",
            //     description: "simple query for A / AAAA records",
            //     result: None,
            // },
        ]
    }

    fn search_terms(&self) -> Vec<&str> {
        constants::commands::SEARCH_TERMS.into()
    }
}

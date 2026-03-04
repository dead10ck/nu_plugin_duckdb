use duckdb::Connection;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_plugin_polars::values::{CustomValueSupport, NuDataFrame};
use nu_protocol::{LabeledError, PipelineData, Signature, Span, SyntaxShape, Value};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{DuckDB, duckdb::constants};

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

        // let config = Config::from_nu(engine.get_plugin_config()?, call)?;
        let db_path = call.nth(0);
        let db_path_span = db_path
            .and_then(|path| Some(path.span()))
            .unwrap_or(Span::unknown());

        let df = NuDataFrame::try_from_pipeline(
            &plugin.polars,
            input,
            input.span().unwrap_or(Span::unknown()),
        )?;

        let db = match db_path {
            None => Connection::open_in_memory(),
            Some(path) => Connection::open(path.as_str().unwrap()),
        }
        .map_err(|err| {
            LabeledError::new("open failed").with_label(err.to_string(), db_path_span)
        })?;

        Ok(PipelineData::Empty)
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
        Signature::build(self.name()).optional(
            constants::flags::PATH,
            SyntaxShape::Filepath,
            "Path to a DuckDB database",
        )
    }

    fn examples(&self) -> Vec<nu_protocol::Example> {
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

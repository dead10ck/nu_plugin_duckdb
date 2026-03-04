use nu_plugin::{Plugin, PluginCommand};
use nu_plugin_polars::PolarsPlugin;
use nu_protocol::ShellError;

pub mod commands;
pub mod config;
pub mod constants;

pub struct DuckDB {
    pub(crate) polars: PolarsPlugin,
}

impl DuckDB {
    pub fn new() -> Result<Self, ShellError> {
        Ok(Self {
            polars: PolarsPlugin::new()?,
        })
    }
}

impl Plugin for DuckDB {
    fn commands(&self) -> Vec<Box<dyn PluginCommand<Plugin = Self>>> {
        vec![Box::new(commands::into::IntoDuckDB)]
    }

    fn version(&self) -> String {
        env!("CARGO_PKG_VERSION").into()
    }
}

use nu_plugin::{Plugin, PluginCommand};

pub mod commands;
pub mod config;
pub mod constants;
pub mod serde;

pub struct DuckDB {
    pub(crate) polars: PolarsPlugin,
}

impl Plugin for DuckDB {
    pub fn new() -> Result<Self, ShellError> {
        Ok(Self {
            polars: PolarsPlugin::new()?,
        })
    }

    fn commands(&self) -> Vec<Box<dyn PluginCommand<Plugin = Self>>> {
        vec![Box::new(commands::into::IntoDuckDB)]
    }

    fn version(&self) -> String {
        env!("CARGO_PKG_VERSION").into()
    }
}

use nu_plugin::{MsgPackSerializer, serve_plugin};
use nu_plugin_duckdb::DuckDB;
use nu_protocol::ShellError;

fn main() -> Result<(), Box<ShellError>> {
    let plugin = DuckDB::new()?;
    serve_plugin(&plugin, MsgPackSerializer);
    Ok(())
}

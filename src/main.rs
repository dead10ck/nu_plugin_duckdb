use nu_plugin::{MsgPackSerializer, serve_plugin};
use nu_plugin_duckdb::DuckDB;

fn main() {
    serve_plugin(&DuckDB, MsgPackSerializer)
}

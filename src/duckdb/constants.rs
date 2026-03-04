pub mod commands {
    pub const INTO_DUCKDB: &str = "into duckdb";
    pub const DUCKDB_OPEN: &str = "duckdb open";

    pub const SEARCH_TERMS: &[&str] = &["duckdb", "conversions"];
}

pub mod flags {
    pub mod path {
        use nu_protocol::SyntaxShape;

        pub const NAME: &str = "path";
        pub const DESC: &str = "Table name";
        pub const SHAPE: SyntaxShape = SyntaxShape::Filepath;
    }

    pub mod table {
        use nu_protocol::SyntaxShape;

        pub const NAME: &str = "table";
        pub const SHORT: Option<char> = Some('t');
        pub const DESC: &str = "Table name";
        pub const SHAPE: SyntaxShape = SyntaxShape::String;
    }
}

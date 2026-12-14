use tupdb_sql_macro::generate_prepared_statements;

generate_prepared_statements!("sql/install_manifest.sql");

#[cfg(test)]
mod tests {
    use super::Tupinstall_manifestSql;
    use rusqlite::Connection;

    #[test]
    fn path_nodes_preserve_optional_owners_and_transaction_rollback() -> rusqlite::Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            "CREATE TABLE Node(id INTEGER PRIMARY KEY, dir INTEGER, name TEXT, type INTEGER, mtime_ns INTEGER, srcid INTEGER);",
        )?;
        let tx = db.unchecked_transaction()?;
        tx.insert_install_path_node(1, "input", 0, 0, None)?;
        tx.insert_install_path_node(1, "output", 4, 0, Some(42))?;
        assert_eq!(
            tx.find_install_child(1, "input", |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .2,
            None
        );
        assert_eq!(
            tx.find_install_child(1, "output", |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .2,
            Some(42)
        );
        tx.rollback()?;
        assert_eq!(
            db.query_row("SELECT count(*) FROM Node", [], |r| r.get::<_, i64>(0))?,
            0
        );
        Ok(())
    }
}

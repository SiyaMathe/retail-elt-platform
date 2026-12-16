# Sample CSV drop

A partner-style file export for `CsvSource`: one `<table>.csv` per contracted table, header
row, ISO timestamps, empty cell = NULL. Customer 503 has an invalid email on purpose, to show
quarantine. Product 104 is soft-deleted.

```bash
make demo-csv   # dry run: extract + validate into memory, print the results
retail-elt run --table products --source csv://examples/csv_drop   # load into DuckDB
```

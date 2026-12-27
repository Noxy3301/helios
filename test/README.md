# Tests

`test/sql/` holds SQL files: MySQL's own `mysqltest` runs `<name>.test` and
compares the output with `<name>.result`. A test that needs only SQL goes here,
in the file of its feature. Each file starts in an empty database whose tables
use Helios by default.

`test/pytest/` holds the scripts, for tests that need threads, restarts or
faults; each connects to a running MySQL on port 3307 and exits non-zero on
failure. `test/pytest/tpc-c/` holds the TPC-C procedure tests and
`test/pytest/utils/` the shared fixtures.

Build the tree and run every test, or a named subset, with the runner, which
starts and stops the storage server and MySQL itself:

```bash
./scripts/build.sh
python3 test/run_tests.py            # every test
python3 test/run_tests.py basic drop_index.py   # named tests
python3 test/run_tests.py --record duckdb_writes   # write its .result; read it before committing
```

The tests need `mysql-connector-python`:

```bash
pip3 install -r test/pytest/requirements.txt
```

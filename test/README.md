# Tests

`test/sql/` holds SQL files: MySQL's own `mysqltest` runs `<name>.test` and
compares the output with `<name>.result`. A test that needs only SQL goes here,
in the file of its feature. Each file starts in an empty database whose tables
use Helios by default.

A test that needs the storage server to restart, or to stop at a debug sync
point, runs `include/restart_storage.sh` with `--exec`, as `restart.test` and
`read_view.test` do.

Build the tree and run every test, or a named subset, with the runner, which
starts and stops the storage server and MySQL itself:

```bash
./scripts/build.sh
python3 test/run_tests.py            # every test
python3 test/run_tests.py basic restart   # named tests
python3 test/run_tests.py --record duckdb_writes   # write its .result; read it before committing
```

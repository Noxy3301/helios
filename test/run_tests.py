import os
import sys
import glob
import argparse
import shutil
import time

SERVER_HOST = "127.0.0.1"
MYSQLD_PORT = "3307"
SERVER_PORT = "9999"


QUIET = "> /dev/null 2>&1"

def restart_services():
  """Restart the storage server and MySQL for a clean state."""
  os.system(f"./scripts/stop_mysql.sh {QUIET}")
  os.system(f"./scripts/stop_server.sh {QUIET}")
  # An interrupted run can leave a contract behind in the local overrides.
  if os.path.exists("helios.local.cnf"):
    os.unlink("helios.local.cnf")
  # The storage restores its PAX catalog and rows at startup, and the suite
  # re-creates tables with different columns.
  # The work directory may be a link onto another volume: clear it, keep it.
  for entry in (os.scandir("helios_data") if os.path.isdir("helios_data") else []):
    shutil.rmtree(entry.path, ignore_errors=True) if entry.is_dir(follow_symlinks=False) else os.unlink(entry.path)
  time.sleep(1)
  if os.system(f"./scripts/start_server.sh {QUIET}") != 0:
    print("Error: start_server.sh failed", file=sys.stderr)
    return False
  time.sleep(2)
  if os.system(f"./scripts/start_mysql.sh --mysqld-port {MYSQLD_PORT} "
               f"--server-host {SERVER_HOST} --server-port {SERVER_PORT} {QUIET}") != 0:
    print("Error: start_mysql.sh failed", file=sys.stderr)
    return False
  return True

def run_sql_file(name):
  """Run one SQL file in its own database and compare the output with its .result."""
  bin_dir = os.path.abspath("build/runtime_output_directory")
  log_dir = os.path.abspath("helios_data/logs")
  login = f"--host={SERVER_HOST} --port={MYSQLD_PORT} --user=root"
  print(f"{name}: ", end="", flush=True)
  return os.system(
      f"{bin_dir}/mysql {login} -e 'DROP DATABASE IF EXISTS {name}; CREATE DATABASE {name}' && "
      f"cd test/sql && {bin_dir}/mysqltest {login} --database={name} --logdir={log_dir} "
      f"--test-file={name}.test --result-file={name}.result {'--record' if args.record else ''}")

def run_tests(names):
  if os.system(f"./scripts/build_partial.sh {QUIET}") != 0:
    print("Error: build_partial.sh failed", file=sys.stderr)
    return 1
  exit_value = 0 if restart_services() else 1
  if exit_value == 0:
    for name in names:
      if run_sql_file(name) != 0:
        exit_value = 1
        # The restart clears helios_data, and the logs of the failure with it.
        os.system(f"mkdir -p build/failed_tests/{name} && cp helios_data/logs/*.log build/failed_tests/{name}")
        # A failed file can leave the server stopped, or held at a sync point.
        if not restart_services():
          break
  os.system(f"./scripts/stop_mysql.sh {QUIET}")
  os.system(f"./scripts/stop_server.sh {QUIET}")
  return exit_value

def main():
  every_test = sorted(os.path.basename(path)[:-len(".test")] for path in glob.glob("test/sql/*.test"))
  names = args.tests or every_test
  unknown = [name for name in names if name not in every_test]
  if unknown:
    sys.exit(f"Error: no such test in test/sql: {', '.join(unknown)}")
  print(f"Running {len(names)} test(s)")
  sys.exit(run_tests(names))

if __name__ == "__main__":
  parser = argparse.ArgumentParser(description='Run the SQL tests')
  parser.add_argument('tests', nargs='*',
                      help='names of the tests to run (e.g., basic duckdb_writes); every test if none is given')
  parser.add_argument('--record', action='store_true',
                      help='write the .result of each test instead of comparing with it')
  args = parser.parse_args()
  main()

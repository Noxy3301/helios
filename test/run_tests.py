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

def run_sql_file(path):
  """Run one SQL file in its own database and compare the output with its .result."""
  name = os.path.splitext(os.path.basename(path))[0]
  bin_dir = os.path.abspath("build/runtime_output_directory")
  log_dir = os.path.abspath("helios_data/logs")
  login = f"--host={SERVER_HOST} --port={MYSQLD_PORT} --user=root"
  print(f"{name}: ", end="", flush=True)
  return os.system(
      f"{bin_dir}/mysql {login} -e 'DROP DATABASE IF EXISTS {name}; CREATE DATABASE {name}' && "
      f"cd test/sql && {bin_dir}/mysqltest {login} --database={name} --logdir={log_dir} "
      f"--test-file={name}.test --result-file={name}.result {'--record' if args.record else ''}")

def run_tests(test_files):
  if os.system(f"./scripts/build_partial.sh {QUIET}") != 0:
    print("Error: build_partial.sh failed", file=sys.stderr)
    return 1
  exit_value = 0
  # The SQL files share one stack; a script may restart or reconfigure its own.
  sql_files = [f for f in test_files if f.endswith(".test")]
  scripts = [f for f in test_files if f not in sql_files]
  if sql_files:
    if restart_services():
      failed = [f for f in sql_files if run_sql_file(f) != 0]
      exit_value = 1 if failed else 0
    else:
      exit_value = 1
  for f in scripts:
    if not restart_services():
      exit_value = 1
      break
    # TPC-C tests take --host/--port; the core tests connect from the env.
    if "/tpc-c/" in f:
      ret = os.system(f"python3 {f} --host {SERVER_HOST} --port {MYSQLD_PORT}")
    else:
      ret = os.system(f"python3 {f}")
    if ret != 0:
      exit_value = 1
  os.system(f"./scripts/stop_mysql.sh {QUIET}")
  os.system(f"./scripts/stop_server.sh {QUIET}")
  return exit_value

def find_test(name):
  """Return the test a path or a bare name, with or without its suffix, stands for."""
  for directory in ("", "test/sql", "test/pytest", "test/pytest/tpc-c"):
    for suffix in ("", ".test", ".py"):
      path = os.path.join(directory, name + suffix)
      if os.path.isfile(path):
        return path
  sys.exit(f"Error: Test file not found: {name}")

def main():
  # Named tests, or every test.
  if args.tests:
    test_files = [find_test(name) for name in args.tests]
  else:
    test_files = sorted(glob.glob("test/sql/*.test"))
    # utils/ holds fixtures, not tests.
    test_files += [f for f in glob.glob("test/pytest/**/*.py", recursive=True) if "/utils/" not in f]

  if not test_files:
    print("Error: No test files found")
    sys.exit(1)

  print(f"Running {len(test_files)} test(s):")
  for f in test_files:
    print(f"  - {f}")
  print()

  exit_value = run_tests(test_files)
  sys.exit(exit_value)

if __name__ == "__main__":
  parser = argparse.ArgumentParser(description='Connect to MySQL')
  parser.add_argument('tests', nargs='*',
                      help='specific test files to run (e.g., basic, drop_index.py, test/pytest/drop_index.py). If not specified, all tests will be run.')
  parser.add_argument('--record', action='store_true',
                      help='write the .result of each SQL file instead of comparing with it')
  args = parser.parse_args()
  main()

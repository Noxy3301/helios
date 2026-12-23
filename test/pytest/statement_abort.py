"""A statement that fails inside BEGIN after a write fails its transaction,
since the plugin cannot undo its writes: the next statement fails with 1213 and
a COMMIT with 1180 (error 149). Each case runs on a Helios table and an InnoDB
twin on both read paths. The failing statement, autocommit statements and the
CLEAN cases, whose failed statement buffered nothing, must match InnoDB.
"""
import argparse
import sys
import time

import mysql.connector

from utils.connection import get_connection

DBNAME = f"ha_helios_stmt_abort_{int(time.time())}"

INT_PK = "id INT PRIMARY KEY, v INT"
UNIQUE = ("id INT PRIMARY KEY, u INT NOT NULL DEFAULT 0, v INT, "
          "UNIQUE KEY uu (u)")
SHORT = "id INT PRIMARY KEY, v VARCHAR(3)"

# Each case: twin DDL body, rows, then the statements of one transaction. The
# last statement fails after an earlier row of it succeeded.
FAILING = [
    ("unique", UNIQUE, "VALUES (1, 10, 1), (2, 20, 2), (3, 21, 3)", [
        "UPDATE {t} SET v = v + 1 WHERE id = 3",
        "UPDATE {t} SET u = u + 1 WHERE id <= 2 ORDER BY id",
    ]),
    ("pk_move", INT_PK, "VALUES (1, 10), (2, 20), (12, 120)", [
        "UPDATE {t} SET v = v + 1 WHERE id = 12",
        "UPDATE {t} SET id = id + 10 ORDER BY id",
    ]),
    ("insert", INT_PK, "VALUES (1, 10), (2, 20)", [
        "INSERT INTO {t} VALUES (5, 50)",
        "INSERT INTO {t} VALUES (6, 60), (1, 99)",
    ]),
    ("strict", SHORT, "VALUES (1, 'a'), (2, 'b')", [
        "UPDATE {t} SET v = 'c' WHERE id = 2",
        "INSERT INTO {t} VALUES (6, 'd'), (7, 'long')",
    ]),
    ("trigger", INT_PK, "VALUES (1, 10), (2, 20)", [
        "INSERT INTO {t} VALUES (5, 50)",
    ]),
]

# Extra DDL per case. The trigger runs a statement on another table of the
# same engine (the UPDATE matches no row), then fails the INSERT that fired it.
SETUP = {
    "trigger": [
        f"CREATE TABLE {{t}}_aux ({INT_PK}) ENGINE={{engine}}",
        "CREATE TRIGGER {t}_ai AFTER INSERT ON {t} FOR EACH ROW BEGIN "
        "UPDATE {t}_aux SET v = 0 WHERE id = -1; "
        "SIGNAL SQLSTATE '45000'; END",
    ],
}

# What follows the failed statement, and the errno Helios returns for it.
NEXT = [
    ("COMMIT", 1180),
    ("SELECT * FROM {t} WHERE id = 1", 1213),
    ("DELETE FROM {t} WHERE id = 2", 1213),
    ("INSERT INTO {t} (id) VALUES (8)", 1213),
]

CLEAN = [
    "BEGIN",
    "UPDATE {t} SET u = u + 100 WHERE id <= 2",
    "INSERT INTO {t} VALUES (4, 40, 4)",
    # Locks the table and fails with 1242 without writing.
    "SELECT (SELECT u FROM {t}) FROM {t}",
    "UPDATE {t} SET id = id + 10 WHERE id = 3",
    "SELECT id, u, v FROM {t}",
    "COMMIT",
    "SELECT id, u, v FROM {t}",
]


def run(cursor, sql):
    """('rows', sorted rows), ('rowcount', n) or ('error', errno, message)."""
    try:
        cursor.execute(sql)
        if cursor.with_rows:
            return "rows", sorted(cursor.fetchall(), key=repr)
        return "rowcount", cursor.rowcount
    except mysql.connector.Error as e:
        return "error", e.errno, e.msg


def twins(cursor, name, ddl, rows, setup=()):
    for engine in ("Helios", "InnoDB"):
        t = f"{name}_{engine.lower()}"
        cursor.execute(f"CREATE TABLE {t} ({ddl}) ENGINE={engine}")
        cursor.execute(f"INSERT INTO {t} {rows}")
        for stmt in setup:
            cursor.execute(stmt.format(t=t, engine=engine))


def compare(helios, innodb, name, stmts):
    """Run stmts on both twins; returns the number of mismatches."""
    failed = 0
    for stmt in stmts:
        got = run(helios, stmt.format(t=f"{name}_helios"))
        want = run(innodb, stmt.format(t=f"{name}_innodb"))
        if got[:2] != want[:2]:
            failed += 1
            print(f"\tFAILED {name}: {stmt}\n\t\thelios {got}\n"
                  f"\t\tinnodb {want}")
    return failed


def main():
    conns = []
    rc = 0
    read_path = None
    try:
        for _ in range(2):
            conn = get_connection(user=args.user, password=args.password)
            conn.autocommit = True
            conns.append(conn)
        helios, innodb = conns[0].cursor(), conns[1].cursor()
        helios.execute("SELECT @@GLOBAL.helios_read_path")
        read_path = helios.fetchone()[0]
        helios.execute(f"DROP DATABASE IF EXISTS {DBNAME}")
        helios.execute(f"CREATE DATABASE {DBNAME}")
        for cursor in (helios, innodb):
            cursor.execute(f"USE {DBNAME}")

        print("STATEMENT ABORT: a failed statement fails its transaction")
        failed = 0
        for path in ("plan", "row"):
            helios.execute(f"SET GLOBAL helios_read_path='{path}'")
            for name, ddl, rows, stmts in FAILING:
                setup = SETUP.get(name, ())
                # BEGIN, stmts on both twins, then after on Helios alone.
                for i, (after, errno) in enumerate(NEXT):
                    case = f"{name}_{i}_{path}"
                    twins(helios, case, ddl, rows, setup)
                    t = f"{case}_helios"
                    before = run(helios, f"SELECT * FROM {t}")
                    for cursor in (helios, innodb):
                        cursor.execute("BEGIN")
                    failed += compare(helios, innodb, case, stmts)
                    innodb.execute("ROLLBACK")

                    got = run(helios, after.format(t=t))
                    if got[:2] != ("error", errno) or (
                            errno == 1180 and "Got error 149" not in got[2]):
                        failed += 1
                        print(f"\tFAILED {case}: {after} returned {got}, "
                              f"want {errno}")
                    # A 1213 rolls the transaction back, so the COMMIT has
                    # nothing to do.
                    if after != "COMMIT" and run(helios, "COMMIT") != (
                            "rowcount", 0):
                        failed += 1
                        print(f"\tFAILED {case}: COMMIT after {errno} failed")
                    after_rows = run(helios, f"SELECT * FROM {t}")
                    if after_rows != before:
                        failed += 1
                        print(f"\tFAILED {case}: rows {after_rows[1]}, "
                              f"before BEGIN {before[1]}")
                # An autocommit statement leaves nothing behind, as on InnoDB.
                case = f"{name}_auto_{path}"
                twins(helios, case, ddl, rows, setup)
                failed += compare(helios, innodb, case,
                                  [stmts[-1], "SELECT * FROM {t}"])
            case = f"clean_{path}"
            twins(helios, case, UNIQUE,
                  "VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3)")
            failed += compare(helios, innodb, case, CLEAN)
        if failed:
            print(f"\t{failed} failures")
            rc = 1
        else:
            print("\tPassed!")
    except mysql.connector.Error as e:
        print(f"\tFAILED (unexpected mysql error): {e}")
        rc = 1
    finally:
        try:
            if read_path is not None:
                conns[0].cursor().execute(
                    f"SET GLOBAL helios_read_path='{read_path}'")
            conns[0].cursor().execute(f"DROP DATABASE IF EXISTS {DBNAME}")
        except (mysql.connector.Error, IndexError):
            pass
        for conn in conns:
            conn.close()
    sys.exit(rc)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--user", default="root")
    parser.add_argument("--password", default="")
    args = parser.parse_args()
    main()

"""INSERT ... SELECT and CREATE TABLE ... SELECT never read through DuckDB.

A commit does not validate what DuckDB read, so two such statements that read
each other's table could both commit in no serial order.
"""

import argparse
import threading

import mysql.connector

from utils.connection import get_connection

DB = 'ha_helios_duckdb_writes'
ER_SECONDARY_ENGINE = 3889
ER_ERROR_DURING_COMMIT = 1180
ROUNDS = 20


def connect(args, mode):
    connection = get_connection(args.user, args.password)
    connection.autocommit = True
    cursor = connection.cursor()
    cursor.execute(f'USE {DB}')
    cursor.execute(f'SET SESSION use_secondary_engine={mode}')
    # Offer every statement to DuckDB, however cheap it is.
    cursor.execute('SET SESSION secondary_engine_cost_threshold=0')
    return connection, cursor


def offloaded(cursor):
    cursor.execute("SHOW SESSION STATUS LIKE 'Secondary_engine_execution_count'")
    return int(cursor.fetchone()[1])


def forced_statements_are_refused(cursor):
    for statement in ('INSERT INTO a SELECT 1, COUNT(*) FROM b',
                      'CREATE TABLE c ENGINE=HELIOS AS SELECT * FROM b'):
        try:
            cursor.execute(statement)
        except mysql.connector.Error as err:
            assert err.errno == ER_SECONDARY_ENGINE, err
            assert 'supports only SELECT' in err.msg, err
        else:
            raise AssertionError(f'DuckDB ran {statement}')


def statements_fall_back_to_the_row_path(cursor):
    before = offloaded(cursor)
    cursor.execute('INSERT INTO b VALUES (7, 7)')
    cursor.execute('INSERT INTO a SELECT 1, COUNT(*) FROM b')
    cursor.execute('CREATE TABLE c ENGINE=HELIOS AS SELECT * FROM b')
    assert offloaded(cursor) == before
    cursor.execute('SELECT * FROM a')
    assert cursor.fetchall() == [(1, 1)]
    cursor.execute('SELECT * FROM c')
    assert cursor.fetchall() == [(7, 7)]
    # The two SELECTs show that DuckDB does take a statement of this session.
    assert offloaded(cursor) == before + 1


def crossed_inserts_commit_in_a_serial_order(args, cursor):
    """Each statement counts the table the other one inserts into."""
    writers = [connect(args, 'ON') for _ in range(2)]

    def insert(writer, target, source):
        start.wait()
        try:
            writer.execute(f'INSERT INTO {target} SELECT 1, COUNT(*) FROM {source}')
        except mysql.connector.Error as err:
            if err.errno != ER_ERROR_DURING_COMMIT:
                errors.append(err)

    for _ in range(ROUNDS):
        cursor.execute('DELETE FROM a')
        cursor.execute('DELETE FROM b')
        start = threading.Barrier(2)
        errors = []
        threads = [threading.Thread(target=insert, args=(writers[0][1], 'a', 'b')),
                   threading.Thread(target=insert, args=(writers[1][1], 'b', 'a'))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert not errors, errors
        cursor.execute('SELECT n FROM a UNION ALL SELECT n FROM b')
        counts = sorted(row[0] for row in cursor.fetchall())
        # An aborted statement leaves one row; two rows must count 0 and 1.
        assert counts in ([], [0], [0, 1]), counts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--user', default='root')
    parser.add_argument('--password', default='')
    args = parser.parse_args()
    connection = get_connection(args.user, args.password)
    setup = connection.cursor()
    setup.execute(f'DROP DATABASE IF EXISTS {DB}')
    setup.execute(f'CREATE DATABASE {DB}')
    setup.execute(f'USE {DB}')
    for table in ('a', 'b'):
        setup.execute(f'CREATE TABLE {table} (id INT PRIMARY KEY, n INT) ENGINE=HELIOS')
        setup.execute(f'ALTER TABLE {table} SECONDARY_ENGINE=HELIOS_DUCKDB')
        setup.execute(f'ALTER TABLE {table} SECONDARY_LOAD')
    try:
        _forced, cursor = connect(args, 'FORCED')
        forced_statements_are_refused(cursor)
        _automatic, cursor = connect(args, 'ON')
        statements_fall_back_to_the_row_path(cursor)
        crossed_inserts_commit_in_a_serial_order(args, cursor)
    finally:
        setup.execute(f'DROP DATABASE IF EXISTS {DB}')
    print('\tok: a writing statement reads through the row path')


if __name__ == '__main__':
    main()

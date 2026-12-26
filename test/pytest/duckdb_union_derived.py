"""A UNION ALL derived table runs on the DuckDB path and matches the row path."""

import argparse

import mysql.connector

from utils.connection import get_connection

DB = 'ha_helios_union_derived'
TABLES = 4


def run(cursor, mode, query):
    cursor.execute(f'SET SESSION use_secondary_engine={mode}')
    cursor.execute(query)
    return cursor.fetchall()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--user', default='root')
    parser.add_argument('--password', default='')
    args = parser.parse_args()
    connection = get_connection(args.user, args.password)
    connection.autocommit = True
    cursor = connection.cursor()
    try:
        cursor.execute(f'DROP DATABASE IF EXISTS {DB}')
        cursor.execute(f'CREATE DATABASE {DB}')
        cursor.execute(f'USE {DB}')
        cursor.execute('CREATE TABLE base (id INT PRIMARY KEY, v INT) '
                       'ENGINE=HELIOS')
        cursor.executemany('INSERT INTO base VALUES (%s,%s)',
                           [(i, i * 10) for i in range(5)])
        cursor.execute('CREATE TABLE dec_a (id INT PRIMARY KEY, '
                       'd DECIMAL(14,4) NOT NULL) ENGINE=HELIOS')
        cursor.execute('INSERT INTO dec_a VALUES (1, 1.5), (2, 2.5)')
        cursor.execute('CREATE TABLE bin_a (id INT PRIMARY KEY, '
                       'b BINARY(2) NOT NULL) ENGINE=HELIOS')
        cursor.execute("INSERT INTO bin_a VALUES (1, 'A')")
        tables = ['base', 'dec_a', 'bin_a']
        for i in range(TABLES):
            cursor.execute(f'CREATE TABLE f{i} (id INT PRIMARY KEY, n INT) '
                           'ENGINE=HELIOS')
            cursor.execute(f'INSERT INTO f{i} VALUES ({i}, {i * 7 + 1})')
            tables.append(f'f{i}')
        for table in tables:
            cursor.execute(f'ALTER TABLE {table} SECONDARY_ENGINE=HELIOS_DUCKDB')
            cursor.execute(f'ALTER TABLE {table} SECONDARY_LOAD')
            cursor.fetchall()

        queries = [
            'SELECT DISTINCT n, id '
            'FROM (SELECT SUM(v) AS s FROM base) AS agg CROSS JOIN '
            '(SELECT * FROM f0 UNION ALL SELECT * FROM f1 UNION ALL '
            'SELECT * FROM f2) AS u ORDER BY id',
            'SELECT a, b FROM (SELECT * FROM f0 UNION ALL '
            'SELECT * FROM f1 WHERE n > 0 UNION ALL '
            'SELECT id + 100, n * 2 FROM f2 UNION ALL '
            'SELECT id, n FROM f3 WHERE n < 0) '
            'AS t (a, b) ORDER BY a',
            'SELECT a FROM (SELECT n FROM f0 UNION ALL '
            'SELECT n FROM f0) AS t (a)',
        ]
        for query in queries:
            expected = run(cursor, 'OFF', query)
            actual = run(cursor, 'FORCED', query)
            assert actual == expected, (query, actual, expected)
        assert len(actual) == 2, actual

        refused = [
            ('SELECT id FROM (SELECT * FROM f0 UNION '
             'SELECT * FROM f1) AS t ORDER BY 1', 'UNION DISTINCT'),
            ('SELECT x FROM (SELECT n AS x FROM f0 UNION ALL '
             'SELECT 1.5 FROM f1) AS t ORDER BY 1', 'column type'),
            ('SELECT x FROM (SELECT d AS x FROM dec_a UNION ALL '
             'SELECT AVG(d) FROM dec_a) AS t ORDER BY 1', 'decimal AVG'),
            ('SELECT x FROM (SELECT b AS x FROM bin_a UNION ALL '
             'SELECT b FROM bin_a) AS t ORDER BY 1', 'binary string'),
            ('WITH RECURSIVE r (n) AS (SELECT id FROM f0 UNION ALL '
             'SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r ORDER BY n',
             'recursive CTE'),
        ]
        for query, reason in refused:
            run(cursor, 'OFF', query)
            try:
                run(cursor, 'FORCED', query)
            except mysql.connector.Error as error:
                assert reason in error.msg, (query, error.msg)
            else:
                raise AssertionError(f'offloaded: {query}')
        print(f'{len(queries)} UNION ALL derived tables matched the row path, '
              f'{len(refused)} refused')
    finally:
        cursor.execute('SET SESSION use_secondary_engine=OFF')
        cursor.execute(f'DROP DATABASE IF EXISTS {DB}')
        cursor.close()
        connection.close()


if __name__ == '__main__':
    main()

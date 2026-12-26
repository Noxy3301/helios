"""Decimal + - * at and past 18 digits matches InnoDB."""

import argparse

from utils.connection import get_connection

# Row 1 puts d * 100000000 at 10^18 unscaled, and row 3 makes a * b and
# d * (1 - a) need more than 18 digits.
ROWS = [
    (1, '100000000.00', 100000000000000, '1000000.00', '1000000.00', '100.00'),
    (2, '1.50', -3, '-2.50', '3.25', '0.01'),
    (3, '-99999999.99', -99999999999999, '-99999999.99', '99999999.99', '999.99'),
]
QUERIES = [
    "SELECT SUM(d * 100000000) FROM t",
    "SELECT SUM(e * 100000) FROM t",
    "SELECT SUM((e * 1000) - 0.1) FROM t",
    "SELECT SUM(c * (1 - c) * (1 + c)) FROM t",
    "SELECT id, (a * b) * c FROM t",
    "SELECT id, a * b + c * c FROM t",
    "SELECT id, 1 - d, 1 + d * (1 - a) FROM t",
    "SELECT id, CASE WHEN id > 0 THEN a * b ELSE 0 END * c FROM t",
    "SELECT SUM(a * b) FROM t",
    "SELECT SUM(a * b) * c FROM t GROUP BY c",
    "SELECT MIN(a * b) * MAX(c) FROM t",
    "SELECT SUM(d * (1 - a) * (1 + c)) FROM t",
    "SELECT SUM(x + 1) FROM (SELECT AVG(a) AS x FROM t) AS q",
]


def rows_of(cursor, query):
    cursor.execute(query)
    return sorted(str(row) for row in cursor.fetchall())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--user', default='root')
    parser.add_argument('--password', default='')
    args = parser.parse_args()
    connection = get_connection(args.user, args.password)
    connection.autocommit = True
    cursor = connection.cursor()
    failed = 0
    try:
        for schema, engine in [('ha_helios_narrow', 'HELIOS'),
                               ('ha_helios_narrow_i', 'InnoDB')]:
            cursor.execute(f'DROP DATABASE IF EXISTS {schema}')
            cursor.execute(f'CREATE DATABASE {schema}')
            cursor.execute(f'USE {schema}')
            cursor.execute('CREATE TABLE t (id INT PRIMARY KEY, d DECIMAL(15,2), '
                           'e DECIMAL(15,0), a DECIMAL(15,2), b DECIMAL(15,2), '
                           f'c DECIMAL(15,2)) ENGINE={engine}')
            cursor.executemany('INSERT INTO t VALUES (%s,%s,%s,%s,%s,%s)', ROWS)
        cursor.execute('USE ha_helios_narrow')
        cursor.execute('ALTER TABLE t SECONDARY_ENGINE=HELIOS_DUCKDB')
        cursor.execute('ALTER TABLE t SECONDARY_LOAD')
        cursor.fetchall()
        for query in QUERIES:
            cursor.execute('USE ha_helios_narrow')
            cursor.execute('SET SESSION use_secondary_engine=FORCED')
            got = rows_of(cursor, query)
            cursor.execute('USE ha_helios_narrow_i')
            cursor.execute('SET SESSION use_secondary_engine=OFF')
            want = rows_of(cursor, query)
            if got != want:
                failed += 1
                print(f'\tfailed: {query}\n\t  got  {got}\n\t  want {want}')
    finally:
        cursor.execute('SET SESSION use_secondary_engine=OFF')
        cursor.execute('DROP DATABASE IF EXISTS ha_helios_narrow')
        cursor.execute('DROP DATABASE IF EXISTS ha_helios_narrow_i')
    if failed:
        print(f'\tfailed: {failed} comparisons differ from InnoDB')
        raise SystemExit(1)
    print('\tok: decimal arithmetic matches InnoDB')


if __name__ == '__main__':
    main()

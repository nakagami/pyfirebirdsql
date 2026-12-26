#!/usr/bin/env python3
import argparse
import statistics
import time
from datetime import date

import firebird.driver as firebird_driver

import firebirdsql


USER = "sysdba"
PASSWORD = "masterkey"
HOST = "localhost"


def pyfirebirdsql_connect(database):
    return firebirdsql.connect(
        host=HOST, database=database, user=USER, password=PASSWORD
    )


def firebird_driver_connect(database):
    return firebird_driver.connect(
        f"{HOST}:{database}", user=USER, password=PASSWORD
    )


DRIVERS = {
    "firebird-driver": firebird_driver_connect,
    "firebirdsql": pyfirebirdsql_connect,
}


def time_case(benchmark, repetitions=5):
    samples = {name: [] for name in DRIVERS}
    for repetition in range(repetitions):
        order = list(DRIVERS)
        if repetition % 2:
            order.reverse()
        for name in order:
            started = time.perf_counter()
            benchmark(DRIVERS[name])
            samples[name].append(time.perf_counter() - started)
    return {name: statistics.median(values) for name, values in samples.items()}


def benchmark_connection(database, rounds):
    def run(connect):
        for _ in range(rounds):
            connect(database).close()

    return run


def benchmark_single_execute(database, rounds, prepared):
    def run(connect):
        connection = connect(database)
        cursor = connection.cursor()
        query = "SELECT 1, 'text' FROM RDB$DATABASE"
        prepare = getattr(cursor, "prepare", None) or cursor.prep
        statement = prepare(query) if prepared else query
        try:
            for _ in range(rounds):
                cursor.execute(statement)
                cursor.fetchone()
        finally:
            connection.close()

    return run


def benchmark_select(database, rounds, fetch_size):
    def run(connect):
        connection = connect(database)
        cursor = connection.cursor()
        query = (
            "SELECT id, value_text, value_int, value_date "
            "FROM benchmark_data ORDER BY id"
        )
        prepare = getattr(cursor, "prepare", None) or cursor.prep
        statement = prepare(query)
        try:
            for _ in range(rounds):
                cursor.execute(statement)
                if fetch_size:
                    rows = []
                    while batch := cursor.fetchmany(fetch_size):
                        rows.extend(batch)
                else:
                    rows = cursor.fetchall()
                if len(rows) != 10000:
                    raise RuntimeError(f"unexpected row count: {len(rows)}")
        finally:
            connection.close()

    return run


def benchmark_executemany(database, rounds):
    values = [(i, f"value-{i}", i * 7, date(2020, 1, 1)) for i in range(rounds)]

    def run(connect):
        connection = connect(database)
        cursor = connection.cursor()
        try:
            cursor.execute("DELETE FROM benchmark_insert")
            cursor.executemany(
                "INSERT INTO benchmark_insert "
                "(id, value_text, value_int, value_date) VALUES (?, ?, ?, ?)",
                values,
            )
            connection.commit()
        finally:
            connection.close()

    return run


def create_database(database):
    try:
        connection = firebirdsql.create_database(
            host=HOST,
            database=database,
            user=USER,
            password=PASSWORD,
            page_size=8192,
        )
    except firebirdsql.DatabaseError:
        connection = pyfirebirdsql_connect(database)
    connection.execute_immediate("RECREATE TABLE benchmark_data ("
                                 "id INTEGER NOT NULL PRIMARY KEY, "
                                 "value_text VARCHAR(100), "
                                 "value_int BIGINT, "
                                 "value_date DATE)")
    connection.execute_immediate("RECREATE TABLE benchmark_insert ("
                                 "id INTEGER NOT NULL PRIMARY KEY, "
                                 "value_text VARCHAR(100), "
                                 "value_int BIGINT, "
                                 "value_date DATE)")
    connection.commit()
    cursor = connection.cursor()
    cursor.executemany(
        "INSERT INTO benchmark_data "
        "(id, value_text, value_int, value_date) VALUES (?, ?, ?, ?)",
        [(i, f"value-{i}", i * 7, date(2020, 1, 1)) for i in range(10000)],
    )
    connection.commit()
    connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", default="/tmp/pyfirebirdsql-benchmark.fdb")
    parser.add_argument("--rounds", type=int, default=1000)
    parser.add_argument("--repetitions", type=int, default=5)
    args = parser.parse_args()

    create_database(args.database)
    cases = {
        "connect/25": benchmark_connection(args.database, 25),
        f"execute/fetchone/{args.rounds}": benchmark_single_execute(
            args.database, args.rounds, False
        ),
        f"prepared/fetchone/{args.rounds}": benchmark_single_execute(
            args.database, args.rounds, True
        ),
        "select/fetchall/10000": benchmark_select(args.database, 3, None),
        "select/fetchmany-512/10000": benchmark_select(args.database, 3, 512),
        f"executemany/{args.rounds}": benchmark_executemany(
            args.database, args.rounds
        ),
    }

    print(f"database={args.database} repetitions={args.repetitions}")
    for case, benchmark in cases.items():
        results = time_case(benchmark, args.repetitions)
        fd_median = results["firebird-driver"]
        fs_median = results["firebirdsql"]
        ratio = fs_median / fd_median
        print(
            f"{case:34} "
            f"firebird-driver={fd_median:.6f}s "
            f"firebirdsql={fs_median:.6f}s ratio={ratio:.2f}x"
        )


if __name__ == "__main__":
    main()

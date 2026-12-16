from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from random import Random
from threading import Barrier

import pytest

from datalevin import connect


SCHEMA = {":fuzz/counter": {":db/valueType": ":db.type/long"}}
COUNTER_QUERY = "[:find ?total . :where [1 :fuzz/counter ?total]]"
COUNTER_DBI = "fuzz"
COUNTER_KEY = "total"
CLIENT_OPTS = {":client-opts": {":pool-size": 1, ":time-out": 10000}}


def _increment(conn, start, delta, commit):
    def apply(tx):
        before = tx.query(COUNTER_QUERY)
        with tx.datalog_kv() as kv:
            assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == before
            after = before + delta
            tx.transact([[":db/add", 1, ":fuzz/counter", after]])
            kv.transact([[":put", COUNTER_DBI, COUNTER_KEY, after]])
            assert tx.query(COUNTER_QUERY) == after
            assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == after
        if not commit:
            tx.abort_transact()
        return before

    start.wait()
    return conn.with_transaction(apply)


@pytest.mark.parametrize("seed,client_count", [(17, 3), (42, 5)])
def test_shared_server_transaction_fuzz(live_server, seed, client_count):
    rng = Random(seed)
    uri = live_server.database_uri(f"python-concurrent-fuzz-{seed}")

    with ExitStack() as stack:
        observer = stack.enter_context(
            connect(uri, schema=SCHEMA, opts=CLIENT_OPTS)
        )
        observer.transact([{":db/id": 1, ":fuzz/counter": 0}])
        kv = stack.enter_context(observer.datalog_kv())
        kv.open_dbi(COUNTER_DBI)
        kv.transact([[":put", COUNTER_DBI, COUNTER_KEY, 0]])
        clients = [
            stack.enter_context(connect(uri, opts=CLIENT_OPTS))
            for _ in range(client_count)
        ]
        workers = stack.enter_context(
            ThreadPoolExecutor(max_workers=client_count)
        )

        expected = 0
        for round_number in range(8):
            start = Barrier(client_count, timeout=10)
            committing = set(
                rng.sample(range(client_count), rng.randrange(1, client_count))
            )
            deltas = [rng.randint(1, 100) for _ in clients]
            futures = [
                workers.submit(_increment, conn, start, delta, i in committing)
                for i, (conn, delta) in enumerate(zip(clients, deltas))
            ]
            context = (
                f"seed {seed}, round {round_number}, deltas {deltas}, "
                f"commits {sorted(committing)}"
            )
            observed = []
            for i, future in enumerate(futures):
                try:
                    observed.append(future.result(timeout=30))
                except Exception as exc:
                    raise AssertionError(f"{context}, client {i}") from exc

            # Positive deltas make the committed serialization order observable.
            # An aborted writer may have started at any committed total.
            committed_totals = {expected}
            for i in sorted(committing, key=observed.__getitem__):
                assert observed[i] == expected, context
                expected += deltas[i]
                committed_totals.add(expected)
            assert all(total in committed_totals for total in observed), context
            assert observer.query(COUNTER_QUERY) == expected, context
            assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == expected, context

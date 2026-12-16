import multiprocessing
import os
import socket
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager, suppress
from random import Random
from select import select
from socketserver import BaseRequestHandler, ThreadingTCPServer
from threading import Barrier, Event, Thread

import pytest

from datalevin import connect, new_client
from datalevin._rust_backend import selected


# Reuse the server process. Each scenario opens its own named database.
pytestmark = pytest.mark.parametrize(
    "live_server", [None], indirect=True, scope="module", ids=["shared"]
)


SCHEMA = {":fuzz/counter": {":db/valueType": ":db.type/long"}}
COUNTER_QUERY = "[:find ?total . :where [1 :fuzz/counter ?total]]"
COUNTER_DBI = "fuzz"
COUNTER_KEY = "total"


def _options(pool_size=1, timeout=10000):
    return {":client-opts": {":pool-size": pool_size, ":time-out": timeout}}


def _open_counter(stack, uri, opts):
    observer = stack.enter_context(connect(uri, schema=SCHEMA, opts=opts))
    observer.transact([{":db/id": 1, ":fuzz/counter": 0}])
    kv = stack.enter_context(observer.datalog_kv())
    kv.open_dbi(COUNTER_DBI)
    kv.transact([[":put", COUNTER_DBI, COUNTER_KEY, 0]])
    return observer, kv


def _stage_increment(tx, delta):
    before = tx.query(COUNTER_QUERY)
    with tx.datalog_kv() as kv:
        assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == before
        after = before + delta
        tx.transact([[":db/add", 1, ":fuzz/counter", after]])
        kv.transact([[":put", COUNTER_DBI, COUNTER_KEY, after]])
        assert tx.query(COUNTER_QUERY) == after
        assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == after
    return before


def _increment(conn, start, delta, commit):
    def apply(tx):
        before = _stage_increment(tx, delta)
        if not commit:
            tx.abort_transact()
        return before

    start.wait()
    return conn.with_transaction(apply)


stress = pytest.mark.skipif(
    os.environ.get("DATALEVIN_STRESS") not in {"1", "burst"},
    reason="set DATALEVIN_STRESS=1 for sustained writer contention",
)
burst = pytest.mark.skipif(
    os.environ.get("DATALEVIN_STRESS") != "burst",
    reason="set DATALEVIN_STRESS=burst for 100 simultaneous transaction opens",
)


@pytest.mark.parametrize(
    "seed,client_count,rounds,mixed",
    [
        pytest.param(17, 3, 8, False, id="seed-17"),
        pytest.param(42, 5, 8, False, id="seed-42"),
        pytest.param(23, 4, 8, True, id="mixed-jvm-native"),
        pytest.param(71, 10, 100, False, marks=stress, id="stress-10"),
        pytest.param(73, 100, 10, False, marks=burst, id="burst-100"),
    ],
)
def test_shared_server_transaction_fuzz(
    live_server, seed, client_count, rounds, mixed
):
    if mixed:
        if selected():
            pytest.skip("the native-only suite must not start the JVM")
        pytest.importorskip("datalevin._rust")
    rng = Random(seed)
    uri = live_server.database_uri(f"python-concurrent-fuzz-{seed}")
    opts = _options(timeout=30000 if client_count >= 10 else 10000)

    with ExitStack() as stack:
        observer, kv = _open_counter(stack, uri, opts)
        clients = []
        for index in range(client_count):
            options = opts
            if mixed and index % 2:
                options = {**opts, ":backend": ":native"}
            clients.append(stack.enter_context(connect(uri, opts=options)))
        workers = stack.enter_context(
            ThreadPoolExecutor(max_workers=client_count)
        )

        expected = 0
        for round_number in range(rounds):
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


@stress
def test_stress_100_pooled_writers(live_server):
    # Use the existing pools so all 100 clients can write at the barrier
    # without authenticating new dedicated transaction sessions.
    uri = live_server.database_uri("pooled-writers")
    schema = {
        ":fuzz/tags": {
            ":db/valueType": ":db.type/long",
            ":db/cardinality": ":db.cardinality/many",
        }
    }
    query = "[:find [?tag ...] :where [1 :fuzz/tags ?tag]]"
    opts = _options(timeout=30000)
    count = 100

    def replace_tag(conn, start, tag):
        changes = [[":db/add", 1, ":fuzz/tags", tag]]
        if tag >= count:
            changes.append([":db/retract", 1, ":fuzz/tags", tag - count])
        start.wait()
        conn.transact(changes)

    with ExitStack() as stack:
        observer = stack.enter_context(connect(uri, schema=schema, opts=opts))
        clients = [
            stack.enter_context(connect(uri, opts=opts)) for _ in range(count)
        ]
        with ThreadPoolExecutor(max_workers=count) as workers:
            for base in range(0, 1000, count):
                start = Barrier(count, timeout=15)
                futures = [
                    workers.submit(replace_tag, conn, start, base + i)
                    for i, conn in enumerate(clients)
                ]
                for future in as_completed(futures, timeout=60):
                    future.result()
                expected = set(range(base, base + count))
                assert set(observer.query(query)) == expected


TRANSFERS = range(1, 18)
BALANCES = "[:find ?e ?balance :where [?e :fuzz/counter ?balance]]"
PAIR = """[:find ?left ?right :where
           [1 :fuzz/counter ?left] [2 :fuzz/counter ?right]]"""


def _transfer(writer, total, checkpoint, done):
    def stage(tx):
        tx.transact([{":db/id": 1, ":fuzz/counter": total - amount}])
        # Both databases have open writers with only one side updated.
        checkpoint.wait()
        checkpoint.wait()
        tx.transact([[":db/add", 2, ":fuzz/counter", amount]])
        if amount % 3 == 0:
            tx.abort_transact()

    try:
        for amount in TRANSFERS:
            writer.with_transaction(stage)
    finally:
        done.set()


def _check_staged(reader, total, checkpoint):
    committed = 0
    for amount in TRANSFERS:
        checkpoint.wait()
        [(left, right)] = reader.query(PAIR)
        assert (left, right) == (total - committed, committed)
        checkpoint.wait()
        if amount % 3:
            committed = amount


def _read_balances(reader, total, done):
    # Each query must see a complete transfer. A commit can land between
    # the two queries, so check the invariant independently for each.
    previous = 0
    while True:
        finished = done.is_set()
        [(one, left), (two, right)] = sorted(reader.query(BALANCES))
        assert (one, two) == (1, 2)
        assert left + right == total
        assert previous <= right <= TRANSFERS[-1]
        assert right == 0 or right % 3 != 0
        [(other_left, other_right)] = reader.query(PAIR)
        assert other_left + other_right == total
        assert right <= other_right <= TRANSFERS[-1]
        assert other_right == 0 or other_right % 3 != 0
        if finished:
            assert right == TRANSFERS[-1]
            return
        previous = other_right


def test_readers_see_only_committed_transfers_across_databases(live_server):
    checkpoint = Barrier(4, timeout=15)
    with ExitStack() as stack:
        participants = []
        for pool_size, total in [(1, 100), (4, 1000)]:
            uri = live_server.database_uri(f"transfers-{pool_size}")
            opts = _options(pool_size)
            writer = stack.enter_context(connect(uri, schema=SCHEMA, opts=opts))
            writer.transact([
                {":db/id": 1, ":fuzz/counter": total},
                {":db/id": 2, ":fuzz/counter": 0},
            ])
            reader = stack.enter_context(connect(uri, opts=opts))
            participants.append((writer, reader, total, Event()))

        with ThreadPoolExecutor(max_workers=6) as workers:
            futures = []
            for writer, reader, total, done in participants:
                futures.extend([
                    workers.submit(_transfer, writer, total, checkpoint, done),
                    workers.submit(_check_staged, reader, total, checkpoint),
                    workers.submit(_read_balances, reader, total, done),
                ])
            for future in as_completed(futures, timeout=60):
                future.result()


def _crash_writer(uri):
    def stage(tx):
        _stage_increment(tx, 100)
        # Skip context managers, socket cleanup and JVM shutdown hooks.
        os._exit(73)

    with connect(uri, opts=_options()) as writer:
        writer.with_transaction(stage)


def _assert_writer_released(observer, kv):
    # Acquiring the slot also waits for cleanup of the abandoned transaction.
    assert observer.with_transaction(lambda tx: _stage_increment(tx, 1)) == 0
    assert observer.query(COUNTER_QUERY) == 1
    assert kv.get_value(COUNTER_DBI, COUNTER_KEY) == 1


def test_client_crash_aborts_staged_writes(live_server):
    uri = live_server.database_uri("writer-crash")
    with ExitStack() as stack:
        observer, kv = _open_counter(stack, uri, _options())
        child = multiprocessing.get_context("spawn").Process(
            target=_crash_writer, args=(uri,)
        )
        child.start()
        try:
            child.join(timeout=45)
            assert child.exitcode == 73
        finally:
            if child.is_alive():
                child.kill()
                child.join()
            child.close()
        _assert_writer_released(observer, kv)


@contextmanager
def _writer_link(server):
    """Route only the writer through a disposable loopback TCP relay."""
    stop = Event()

    class Relay(BaseRequestHandler):
        def handle(self):
            address = ("127.0.0.1", server.port)
            with socket.create_connection(address, timeout=5) as upstream:
                peers = {self.request: upstream, upstream: self.request}
                while not stop.is_set():
                    for source in select(list(peers), [], [], 0.05)[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        peers[source].sendall(data)

    with ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        thread = Thread(target=relay.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield relay.server_address[1]
        finally:
            stop.set()
            relay.shutdown()
            thread.join()


@pytest.mark.parametrize("failure", ["disconnect", "network-loss"])
def test_interrupted_writer_aborts_staged_writes(live_server, failure):
    uri = live_server.database_uri(f"writer-{failure}")
    with ExitStack() as stack, ExitStack() as link:
        observer, kv = _open_counter(stack, uri, _options())
        if failure == "network-loss":
            port = link.enter_context(_writer_link(live_server))
            uri = uri.replace(f":{live_server.port}/", f":{port}/")
            interrupt = link.close
        else:
            admin = stack.enter_context(new_client(live_server.admin_uri()))
            existing = set(admin.show_clients())

            def interrupt():
                # JVM connections have a dedicated transaction session.
                sessions = set(admin.show_clients()) - existing
                assert sessions
                for client_id in sessions:
                    admin.disconnect_client(client_id)

        writer = connect(uri, opts=_options(timeout=3000))
        try:
            interrupted = False

            def stage(tx):
                nonlocal interrupted
                _stage_increment(tx, 100)
                interrupt()
                interrupted = True

            with pytest.raises(Exception):
                writer.with_transaction(stage)
            assert interrupted
            _assert_writer_released(observer, kv)
        finally:
            # Closing a disconnected handle can itself report transport loss.
            with suppress(Exception):
                writer.close()

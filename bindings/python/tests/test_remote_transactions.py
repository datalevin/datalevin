import pytest

from datalevin import connect, open_kv, prepare_query, with_transaction
from datalevin._rust_backend import selected


OPTIONS = {":client-opts": {":pool-size": 1, ":time-out": 5000}}
NAME_QUERY = "[:find ?name . :where [1 :name ?name]]"


def test_remote_datalog_transaction_shares_its_writer_with_kv(live_server):
    uri = live_server.database_uri("python-datalog-tx")
    schema = {":name": {":db/valueType": ":db.type/string"}}
    with (
        connect(uri, schema=schema, opts=OPTIONS) as conn,
        connect(uri, opts=OPTIONS) as observer,
    ):
        conn.transact([{":db/id": 1, ":name": "before"}])
        with conn.datalog_kv() as kv:
            kv.open_dbi("app")
        prepared = []

        def stage(tx):
            assert tx.transact_ack([[":db/add", 1, ":name", "after"]]) == (
                ":transacted"
            )
            assert tx.query(NAME_QUERY) == "after"
            query = prepare_query(tx, NAME_QUERY)
            assert query([]) == "after"
            assert tx.prepare_pull("[:name]")(1) == {":name": "after"}
            with tx.datalog_kv() as kv:
                kv.transact([[":put", "app", "key", "staged"]])
                read = kv.prepare_get_value("app")
                assert read("key") == "staged"
                assert kv.with_transaction(lambda view: view.get_value(
                    "app", "key",
                )) == "staged"
            with observer.datalog_kv() as kv:
                assert kv.get_value("app", "key") is None
            assert observer.query(NAME_QUERY) == "before"
            prepared.extend([(query, []), (read, "key")])
            return "callback result"

        assert with_transaction(conn, stage) == "callback result"
        assert observer.query(NAME_QUERY) == "after"
        with observer.datalog_kv() as kv:
            assert kv.get_value("app", "key") == "staged"
        if selected():
            for read, value in prepared:
                with pytest.raises(RuntimeError, match="Transaction is closed"):
                    read(value)

        def rollback(tx):
            tx.transact([[":db/add", 1, ":name", "aborted"]])
            with tx.datalog_kv() as kv:
                kv.transact([[":del", "app", "key"]])
            tx.abort_transact()
            return "rolled back"

        assert conn.with_transaction(rollback) == "rolled back"
        assert observer.query(NAME_QUERY) == "after"
        with observer.datalog_kv() as kv:
            assert kv.get_value("app", "key") == "staged"


def test_remote_kv_transaction_commits_or_rolls_back(live_server):
    uri = live_server.database_uri("python-kv-tx")
    with (
        open_kv(uri, opts=OPTIONS) as kv,
        open_kv(uri, opts=OPTIONS) as observer,
    ):
        kv.open_dbi("items")
        with kv.transaction() as tx:
            with pytest.raises(Exception, match="transaction"):
                tx.open_dbi("inside")
            assert "items" in tx.list_dbis()
            tx.transact([[":put", "items", "a", "committed"]])
            read = tx.prepare_get_value("items")
            assert read("a") == "committed"
            assert tx.entries("items") == 1
            assert observer.get_value("items", "a") is None
            assert tx.commit() is None
            assert not tx.active()
        assert observer.get_value("items", "a") == "committed"

        with kv.transaction() as tx:
            tx.transact([[":put", "items", "a", "aborted"]])
        assert observer.get_value("items", "a") == "committed"

        def fail(tx):
            tx.transact([[":put", "items", "b", "aborted"]])
            if selected():
                with pytest.raises(Exception, match="after its callback"):
                    tx.commit()
            raise ValueError("callback failed")

        with pytest.raises(Exception, match="callback failed"):
            kv.with_transaction(fail)
        assert observer.get_value("items", "b") is None
        value = kv.with_transaction(lambda tx: tx.get_value("items", "a"))
        assert value == "committed"

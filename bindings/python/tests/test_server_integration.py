from __future__ import annotations

from contextlib import suppress
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from importlib.util import find_spec
import math
import time
import uuid

import pytest

from datalevin import connect, datom, fill_db, init_db, new_client
from datalevin._rust_backend import selected
from datalevin.errors import DatalevinJavaError


pytestmark = pytest.mark.usefixtures("require_runtime")

CLIENT_OPTS = {
    ":pool-size": 1,
    ":time-out": 5000,
    ":ha-write-retry-timeout-ms": 5000,
    ":ha-write-retry-delay-ms": 100,
}
SCHEMA = {
    ":name": {
        ":db/valueType": ":db.type/string",
        ":db/unique": ":db.unique/identity",
    }
}


def _matches_permission(permission: dict, act: str, obj: str) -> bool:
    return permission.get(":permission/act") == act and permission.get(":permission/obj") == obj


def test_remote_datetime_millisecond_precision(live_server) -> None:
    uri = live_server.database_uri(f"py-instants-{uuid.uuid4().hex}")
    utc = timezone.utc
    offset = timezone(timedelta(hours=5, minutes=30))
    exact = datetime(1970, 1, 1, 0, 0, 1, 1000, utc)
    values = [
        datetime(1970, 1, 1, 5, 29, 59, 999700, offset),
        exact,
        datetime(2025, 1, 1, 0, 0, 0, 999700),
    ]
    schema = {":when": {":db/valueType": ":db.type/instant"}}
    with connect(uri, schema=schema) as conn:
        conn.transact([
            {":db/id": -i, ":when": value}
            for i, value in enumerate(values, 1)
        ])
        stored = conn.query("[:find [?v ...] :where [_ :when ?v]]")
        assert sorted(stored) == [
            datetime(1969, 12, 31, 23, 59, 59, 999000, utc),
            exact,
            datetime(2025, 1, 1, 0, 0, 0, 999000, utc),
        ]


def test_remote_query_ratios(live_server) -> None:
    uri = live_server.database_uri(f"py-ratios-{uuid.uuid4().hex}")
    with connect(uri) as conn:
        third = conn.query("[:find ?x . :in $ :where [(/ 1 3) ?x]]")
        query = conn.prepare_query(
            "[:find ?x ?y :in $ :where [(/ -10 6) ?x] "
            "[(/ -18446744073709551617 18446744073709551619) ?y]]"
        )
        [(negative, wide)] = query([])
        whole = conn.query("[:find ?x . :in $ :where [(/ 6 3) ?x]]")
        assert whole == 2
        for result, expected in [
            (third, Fraction(1, 3)),
            (negative, Fraction(-5, 3)),
            (wide, Fraction(-(2**64 + 1), 2**64 + 3)),
        ]:
            # The JVM exposes clojure.lang.Ratio through JPype.
            assert str(result) == str(expected)
            if selected():
                assert isinstance(result, Fraction)
                assert result == expected


def test_remote_bulk_load(live_server) -> None:
    uri = live_server.database_uri(f"py-bulk-{uuid.uuid4().hex}")
    schema = {":value": {":db/valueType": ":db.type/long"}}
    query = "[:find (count ?e) . :where [?e :value]]"
    # More than 1,000 datoms exercises multiple copy-in wire frames.
    with init_db([(i, ":value", i) for i in range(1, 1004)], dir=uri, schema=schema) as conn:
        with connect(uri) as observer:
            assert conn.query(query) == 1003
            assert observer.query(query) == 1003
            assert fill_db(conn, [(2000, ":value", 2000)]) is conn
            assert conn.fill_db([datom(2001, ":value", 2001)]) is conn
            assert observer.query(query) == 1005
            conn.transact([{":db/id": -1, ":value": 9999}])
            assert conn.query("[:find ?e . :where [?e :value 9999]]") == 2002
    with connect(uri) as reopened:
        assert reopened.query(query) == 1006


def test_remote_bulk_load_corrects_values_by_schema(live_server) -> None:
    uri = live_server.database_uri(f"py-bulk-typed-{uuid.uuid4().hex}")
    schema = {
        ":ratio": {":db/valueType": ":db.type/double"},
        ":tag": {":db/valueType": ":db.type/keyword"},
    }
    with init_db([(1, ":ratio", 2), (1, ":tag", "red")], dir=uri, schema=schema) as conn:
        fill_db(conn, [(2, ":ratio", 3)])
        ratios = conn.query("[:find [?r ...] :where [_ :ratio ?r]]")
        assert sorted(ratios) == [2.0, 3.0]
        assert all(isinstance(r, float) for r in ratios)
        assert conn.query("[:find ?e . :where [?e :tag :red]]") == 1


def test_remote_bulk_load_numeric_coercion(live_server) -> None:
    schema = {
        ":number": {":db/valueType": ":db.type/long"},
        ":single": {":db/valueType": ":db.type/float"},
        ":text": {":db/valueType": ":db.type/string"},
    }
    max_float = float.fromhex("0x1.fffffep127")
    limit = float(2**63)
    big = 2**63 + 2
    accepted = [
        (1, ":number", -2.7),
        (2, ":number", limit),
        (3, ":number", -limit),
        (4, ":single", max_float),
        (5, ":single", 2**62 + 2**38 + 1),
        (6, ":text", big),
        (7, ":text", Decimal("1.230")),
        (8, ":text", math.inf),
        (9, ":text", [big, Decimal("1.230")]),
    ]
    rejected = [
        (":number", 1e100),
        (":number", math.nextafter(-limit, -math.inf)),
        (":single", 1e100),
        (":single", math.nextafter(max_float, math.inf)),
        (":single", -math.inf),
    ]

    def load(backend):
        uri = live_server.database_uri(f"py-coercion-{uuid.uuid4().hex}")
        opts = {":backend": backend}
        with init_db(accepted, dir=uri, schema=schema, opts=opts) as conn:
            for attr, value in rejected:
                with pytest.raises(DatalevinJavaError):
                    fill_db(conn, [(10, ":text", "partial"), (11, attr, value)])
        # Check persisted values and that no part of a rejected load survived.
        with connect(uri, opts=opts) as reopened:
            return {
                attr: sorted(
                    tuple(row) for row in reopened.query(
                        f"[:find ?e ?v :where [?e {attr} ?v]]"
                    )
                )
                for attr in schema
            }

    # Keep native-only runs JVM-free. When both clients are installed,
    # compare the same inputs directly against the JVM in the default run.
    backend = "native" if selected() else "jvm"
    actual = load(backend)
    assert actual == {
        ":number": [(1, -2), (2, 2**63 - 1), (3, -(2**63))],
        ":single": [(4, max_float), (5, float(2**62))],
        ":text": [(6, str(big)), (7, "1.230"), (8, "Infinity"), (9, f"[{big} 1.230M]")],
    }
    if backend == "jvm" and find_spec("datalevin._rust") is not None:
        assert load("native") == actual


def _wait_for(predicate, timeout: float = 5.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def test_remote_python_surface_works_against_live_server(live_server) -> None:
    db_name = f"py-remote-{uuid.uuid4().hex}"
    client = new_client(live_server.admin_uri(), opts=CLIENT_OPTS)

    try:
        assert client.disconnected() is False

        client.create_database(db_name, "datalog")
        assert db_name in client.list_databases()

        open_info = client.open_database(db_name, "datalog", schema=SCHEMA, info=True)
        assert isinstance(open_info, dict)
        assert db_name in client.list_databases_in_use()
        replica_status = client.replica_status(db_name)
        assert replica_status[":db-name"] == db_name
        assert replica_status[":replica-running?"] is False

        with connect(
            live_server.database_uri(db_name),
            schema=SCHEMA,
            opts={":client-opts": CLIENT_OPTS},
        ) as conn:
            conn.transact([{":db/id": -1, ":name": "Ada"}])

            assert conn.query("[:find ?e . :in $ ?attr ?value :where [?e ?attr ?value]]", ":name", "Ada") == 1
            assert conn.pull([":name"], 1) == {":name": "Ada"}
    finally:
        with suppress(Exception):
            client.close_database(db_name)
        with suppress(Exception):
            client.drop_database(db_name)
        client.disconnect()

    assert client.disconnected() is True


def test_remote_admin_user_role_and_permission_flow(live_server) -> None:
    suffix = uuid.uuid4().hex
    db_name = f"py-admin-db-{suffix}"
    username = f"py-admin-user-{suffix}"
    password = "secret-one"
    new_password = "secret-two"
    role = f"py-admin-role-{suffix}"
    role_key = f":{role}"
    permission_act = ":datalevin.server/alter"
    permission_obj = ":datalevin.server/database"
    admin_client = new_client(live_server.admin_uri(), opts=CLIENT_OPTS)

    try:
        admin_client.create_database(db_name, "datalog")
        open_info = admin_client.open_database(db_name, "datalog", schema=SCHEMA, info=True)
        assert isinstance(open_info, dict)
        assert db_name in admin_client.list_databases()
        assert db_name in admin_client.list_databases_in_use()

        admin_client.create_user(username, password)
        admin_client.reset_password(username, new_password)
        admin_client.create_role(role)
        admin_client.assign_role(role, username)
        admin_client.grant_permission(role, permission_act, permission_obj, db_name)

        assert username in admin_client.list_users()
        assert role_key in set(admin_client.list_roles())
        assert role_key in set(admin_client.list_user_roles(username))
        assert any(
            _matches_permission(permission, permission_act, permission_obj)
            for permission in admin_client.list_role_permissions(role)
        )
        assert any(
            _matches_permission(permission, permission_act, permission_obj)
            for permission in admin_client.list_user_permissions(username)
        )
        assert username in set(
            admin_client.query_system(
                "[:find [?u ...] :where [?e :user/name ?u]]",
            )
        )
        assert db_name in set(
            admin_client.query_system(
                "[:find [?name ...] :where [?e :database/name ?name]]",
            )
        )

        user_client = new_client(live_server.admin_uri(username, new_password), opts=CLIENT_OPTS)
        try:
            assert user_client.disconnected() is False
            with pytest.raises(DatalevinJavaError):
                user_client.list_databases()

            with connect(
                live_server.database_uri(db_name, username, new_password),
                opts={":client-opts": CLIENT_OPTS},
            ) as conn:
                conn.transact([{":db/id": -1, ":name": "Ada"}])
                assert conn.query("[:find ?name . :where [?e :name ?name]]") == "Ada"
        finally:
            user_client.disconnect()

        admin_client.revoke_permission(role, permission_act, permission_obj, db_name)
        admin_client.withdraw_role(role, username)

        assert role_key not in set(admin_client.list_user_roles(username))
        assert not any(
            _matches_permission(permission, permission_act, permission_obj)
            for permission in admin_client.list_role_permissions(role)
        )
    finally:
        with suppress(Exception):
            admin_client.close_database(db_name)
        with suppress(Exception):
            admin_client.drop_role(role)
        with suppress(Exception):
            admin_client.drop_user(username)
        with suppress(Exception):
            admin_client.drop_database(db_name)
        admin_client.disconnect()


def test_remote_admin_can_disconnect_other_clients(live_server) -> None:
    db_name = f"py-clients-db-{uuid.uuid4().hex}"
    admin_client = new_client(live_server.admin_uri(), opts=CLIENT_OPTS)
    other_client = new_client(live_server.admin_uri(), opts=CLIENT_OPTS)

    try:
        admin_id = admin_client.client_id()
        other_id = other_client.client_id()

        admin_client.create_database(db_name, "datalog")
        admin_client.open_database(db_name, "datalog", schema=SCHEMA)

        clients = admin_client.show_clients()
        assert admin_id in clients
        assert other_id in clients
        assert isinstance(clients[admin_id], dict)
        assert isinstance(clients[other_id], dict)

        admin_client.disconnect_client(other_id)

        assert _wait_for(lambda: other_id not in admin_client.show_clients())
        assert _wait_for(other_client.disconnected)
        with pytest.raises(RuntimeError):
            other_client.list_databases()
    finally:
        with suppress(Exception):
            admin_client.close_database(db_name)
        with suppress(Exception):
            admin_client.drop_database(db_name)
        with suppress(Exception):
            other_client.disconnect()
        admin_client.disconnect()

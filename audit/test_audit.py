import os
import psycopg
import pytest
from audit.audit_writer import process_batch


class FakeKafkaMessage:
    def __init__(self, topic: str, partition: int, offset: int, value: str):
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value.encode("utf-8")

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value


def test_audit_batch_deduplication_and_dead_letter_isolation():
    pg_dsn = os.environ.get("EQ_PG_DSN", "")
    if not pg_dsn:
        pytest.skip("EQ_PG_DSN not set; skipping PostgreSQL audit integration test")

        with psycopg.connect(pg_dsn) as conn:
            with open("audit/schema.sql") as f:
                conn.execute(f.read())
            conn.execute(
                "TRUNCATE executions, child_slices, parent_orders, order_events, order_events_dead RESTART IDENTITY"
            )
            conn.commit()

            ev1 = '{"seq":1,"ts":1000,"order_id":701,"type":"ORDER_ACCEPTED","client_id":"ALGO_CLIENT1","cl_ord_id":"A-1","symbol":"AAPL","side":"BUY","ord_type":"LIMIT","tif":"DAY","strategy":"SOR","price":150000000,"qty":100000000,"expires_at":0}'
            bad = "{corrupt json"
            ev2 = '{"seq":2,"ts":1001,"order_id":701,"type":"CHILD_ROUTED","child_order_id":702,"venue_id":"VENUE1","price":150000000,"qty":100000000}'
            ev3 = '{"seq":3,"ts":1002,"order_id":701,"type":"ORDER_EXECUTED","child_order_id":702,"venue_id":"VENUE1","price":150000000,"fill_qty":100000000,"cum_qty":100000000,"leaves_qty":0,"is_final":true}'

            msgs = [
                FakeKafkaMessage("equity.order.events", 0, 10, ev1),
                FakeKafkaMessage("equity.order.events", 0, 11, bad),
                FakeKafkaMessage("equity.order.events", 0, 12, ev2),
                FakeKafkaMessage("equity.order.events", 0, 13, ev3),
            ]
            # Make sure these 5 lines are indented inside `with psycopg.connect(pg_dsn) as conn:`
            process_batch(conn, msgs)

            row = conn.execute(
                "SELECT state, cum_qty, leaves_qty FROM parent_orders WHERE order_id = 701"
            ).fetchone()
            assert row == ("FILLED", 100000000, 0)
            dead_count = conn.execute(
                "SELECT COUNT(*) FROM order_events_dead"
            ).fetchone()[0]
            assert dead_count == 1

import argparse
import json
import signal
import sys
import psycopg
from confluent_kafka import Consumer, KafkaError


def apply_event_sql(
    cur: psycopg.Cursor, topic: str, partition: int, offset: int, raw: str
) -> None:
    data = json.loads(raw)
    ev_type = data["type"]
    order_id = int(data["order_id"])
    seq = int(data.get("seq", 0))
    ts_ns = int(data.get("ts", 0))

    cur.execute(
        """
        INSERT INTO order_events (topic, partition_id, kafka_offset, seq, ts_ns, order_id, event_type, payload)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING
        """,
        (topic, partition, offset, seq, ts_ns, order_id, ev_type, raw),
    )
    if cur.rowcount == 0:
        return  # Duplicate replay offset — already projected

    if ev_type == "ORDER_ACCEPTED":
        qty = int(data["qty"])
        cur.execute(
            """
            INSERT INTO parent_orders
              (order_id, client_id, cl_ord_id, symbol, side, ord_type, tif, strategy, limit_price, order_qty, cum_qty, leaves_qty, state)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0, %s, 'NEW')
            ON CONFLICT (order_id) DO NOTHING
            """,
            (
                order_id,
                data["client_id"],
                data.get("cl_ord_id", ""),
                data["symbol"],
                data["side"],
                data["ord_type"],
                data.get("tif", "DAY"),
                data.get("strategy", "SOR"),
                int(data.get("price", 0)),
                qty,
                qty,
            ),
        )
    elif ev_type == "CHILD_ROUTED":
        cur.execute(
            """
            INSERT INTO child_slices (child_order_id, order_id, venue_id, price, qty, status)
            VALUES (%s, %s, %s, %s, %s, 'ACTIVE')
            ON CONFLICT (child_order_id) DO NOTHING
            """,
            (
                int(data["child_order_id"]),
                order_id,
                data["venue_id"],
                int(data.get("price", 0)),
                int(data["qty"]),
            ),
        )
    elif ev_type == "SLICE_CANCELLED":
        cur.execute(
            "UPDATE child_slices SET status = 'CANCELED', updated_at = NOW() WHERE child_order_id = %s",
            (int(data["child_order_id"]),),
        )
    elif ev_type == "ORDER_EXECUTED":
        is_final = bool(data["is_final"])
        new_state = "FILLED" if is_final else "PARTIALLY_FILLED"
        child_id = int(data["child_order_id"])
        cur.execute(
            """
            UPDATE parent_orders
            SET cum_qty = %s, leaves_qty = %s, state = %s, updated_at = NOW()
            WHERE order_id = %s
            """,
            (int(data["cum_qty"]), int(data["leaves_qty"]), new_state, order_id),
        )
        cur.execute(
            "UPDATE child_slices SET status = %s, updated_at = NOW() WHERE child_order_id = %s",
            (new_state, child_id),
        )
        cur.execute(
            """
            INSERT INTO executions (exec_seq, order_id, child_order_id, venue_id, fill_price, fill_qty, ts_ns)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (exec_seq) DO NOTHING
            """,
            (
                seq,
                order_id,
                child_id,
                data["venue_id"],
                int(data["price"]),
                int(data["fill_qty"]),
                ts_ns,
            ),
        )
    elif ev_type == "ORDER_CANCELLED":
        cur.execute(
            "UPDATE parent_orders SET state = 'CANCELED', leaves_qty = %s, updated_at = NOW() WHERE order_id = %s",
            (int(data["leaves_qty"]), order_id),
        )
    elif ev_type == "ORDER_EXPIRED":
        cur.execute(
            "UPDATE parent_orders SET state = 'EXPIRED', leaves_qty = %s, updated_at = NOW() WHERE order_id = %s",
            (int(data["leaves_qty"]), order_id),
        )


def process_batch(conn: psycopg.Connection, messages: list) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            for msg in messages:
                raw = (
                    msg.value().decode("utf-8", errors="replace") if msg.value() else ""
                )
                try:
                    with conn.transaction():  # Savepoint isolates malformed rows without rolling back batch
                        apply_event_sql(
                            cur, msg.topic(), msg.partition(), msg.offset(), raw
                        )
                except Exception as exc:
                    cur.execute(
                        """
                        INSERT INTO order_events_dead (topic, partition_id, kafka_offset, raw_payload, error_reason)
                        VALUES (%s, %s, %s, %s, %s)
                        """,
                        (msg.topic(), msg.partition(), msg.offset(), raw, str(exc)),
                    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Idempotent Kafka -> PostgreSQL Equities Audit Writer"
    )
    parser.add_argument("--brokers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="equity.order.events")
    parser.add_argument("--group", default="eq-audit-writer")
    parser.add_argument(
        "--pg-dsn", default="postgresql://eq:eq_dev_password@127.0.0.1:5432/eq_audit"
    )
    parser.add_argument("--schema", default="audit/schema.sql")
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args()

    running = True

    def _stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    with psycopg.connect(args.pg_dsn) as conn:
        with open(args.schema) as f:
            conn.execute(f.read())
        conn.commit()

        consumer = Consumer(
            {
                "bootstrap.servers": args.brokers,
                "group.id": args.group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe([args.topic])
        print(f"[audit_writer] Subscribed to {args.topic} -> PostgreSQL")

        try:
            while running:
                batch = consumer.consume(num_messages=args.batch_size, timeout=0.5)
                valid = [m for m in batch if m is not None and not m.error()]
                if not valid:
                    continue
                process_batch(conn, valid)
                consumer.commit(asynchronous=False)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()

"""Queue a few jobs for the tasks in ``tasks.py``. See that file for how to run this."""

from __future__ import annotations

from tasks import app, charge_order, resize_image, send_welcome_email


def main() -> None:
    with app:
        app.enqueue(send_welcome_email, {"to": "ada@example.com"})

        # Runs before the other jobs of its queue.
        app.enqueue(resize_image, {"path": "cover.png", "width": 1200}, priority=10)
        for name in ("a.png", "b.png", "c.png"):
            app.enqueue(resize_image, {"path": name, "width": 400})

        # Not before ten seconds from now.
        app.enqueue(send_welcome_email, {"to": "later@example.com"}, delay=10)

        # However often this script runs, order 1001 is charged once.
        charge = app.enqueue(
            charge_order, {"order_id": 1001, "amount": 49.0}, idempotency_key="charge-order-1001"
        )
        print(f"charge for order 1001 is job {charge.id} ({charge.state.value})")

        # This one can never succeed; it ends up dead after a single attempt.
        app.enqueue(charge_order, {"order_id": 1002, "amount": -5.0})

    print("jobs queued; start a worker with: perdure worker --app tasks:app")


if __name__ == "__main__":
    main()

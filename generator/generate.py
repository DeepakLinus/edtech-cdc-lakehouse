"""Synthetic edtech lead-funnel generator. All data is fake."""
import argparse
import logging
import os
import random
import time
import uuid
from collections import Counter

import psycopg
from faker import Faker

DSN = os.getenv("PG_DSN", "postgresql://edtech:edtech@localhost:5433/edtech")
log = logging.getLogger("generator")

TRANSITIONS = {
    "new": {"contacted": 0.85, "lost": 0.15},
    "contacted": {"demo_booked": 0.55, "lost": 0.45},
    "demo_booked": {"demo_done": 0.75, "lost": 0.25},
    "demo_done": {"enrolled": 0.35, "lost": 0.65},
}
SOURCES = ["organic", "google_ads", "youtube", "referral", "app"]
METHODS = ["upi", "card", "netbanking", "emi"]


def next_status(current, rng):
    options = TRANSITIONS[current]
    return rng.choices(list(options), weights=list(options.values()))[0]


def seed_reference_data(conn, fake, rng):
    if conn.execute("SELECT count(*) FROM courses").fetchone()[0]:
        return
    with conn.transaction():
        for _ in range(20):
            conn.execute(
                "INSERT INTO counsellors (name, team) VALUES (%s, %s)",
                (fake.name(), rng.choice(["north", "south", "east", "west"])),
            )
        for grade in range(6, 13):
            for subject in ("Maths", "Science"):
                conn.execute(
                    "INSERT INTO courses (name, grade, price_paise) VALUES (%s, %s, %s)",
                    (f"{subject} Class {grade}", grade, rng.randrange(10, 60) * 100_000),
                )
    log.info("Seeded counsellors and courses")


def create_lead(conn, fake, rng):
    grade = rng.randint(6, 12)
    student_id = conn.execute(
        "INSERT INTO students (name, email, grade, city) "
        "VALUES (%s, %s, %s, %s) RETURNING student_id",
        (fake.name(), f"student.{uuid.uuid4().hex[:12]}@example.com", grade, fake.city()),
    ).fetchone()[0]
    conn.execute(
        """INSERT INTO leads (student_id, course_id, counsellor_id, source)
           VALUES (%s,
                   (SELECT course_id FROM courses WHERE grade = %s
                    ORDER BY random() LIMIT 1),
                   (SELECT counsellor_id FROM counsellors ORDER BY random() LIMIT 1),
                   %s)""",
        (student_id, grade, rng.choice(SOURCES)),
    )
    return True


def advance_lead(conn, fake, rng):
    row = conn.execute(
        """SELECT lead_id, student_id, course_id, status FROM leads
           WHERE status NOT IN ('enrolled', 'lost')
           ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED"""
    ).fetchone()
    if row is None:
        return False
    lead_id, student_id, course_id, current = row
    new = next_status(current, rng)
    conn.execute("UPDATE leads SET status = %s WHERE lead_id = %s", (new, lead_id))

    if new == "demo_booked":
        conn.execute(
            "INSERT INTO demo_sessions (lead_id, scheduled_at) "
            "VALUES (%s, now() + make_interval(hours => %s))",
            (lead_id, rng.randint(1, 72)),
        )
    elif current == "demo_booked":
        demo_status = "done" if new == "demo_done" else "no_show"
        conn.execute(
            "UPDATE demo_sessions SET status = %s WHERE lead_id = %s",
            (demo_status, lead_id),
        )
    elif new == "enrolled":
        enrollment_id = conn.execute(
            "INSERT INTO enrollments (lead_id, student_id, course_id) "
            "VALUES (%s, %s, %s) RETURNING enrollment_id",
            (lead_id, student_id, course_id),
        ).fetchone()[0]
        conn.execute(
            """INSERT INTO payments (enrollment_id, amount_paise, method)
               SELECT %s, price_paise, %s FROM courses WHERE course_id = %s""",
            (enrollment_id, rng.choice(METHODS), course_id),
        )
    return True


def refund_payment(conn, fake, rng):
    row = conn.execute(
        """UPDATE payments SET status = 'refunded', refunded_at = now()
           WHERE payment_id = (SELECT payment_id FROM payments
                               WHERE status = 'success' ORDER BY random() LIMIT 1)
           RETURNING enrollment_id"""
    ).fetchone()
    if row is None:
        return False
    conn.execute(
        "UPDATE enrollments SET status = 'cancelled' WHERE enrollment_id = %s", row
    )
    return True


def delete_lost_lead(conn, fake, rng):
    cur = conn.execute(
        """DELETE FROM leads WHERE lead_id = (
               SELECT lead_id FROM leads WHERE status = 'lost'
               ORDER BY random() LIMIT 1)"""
    )
    return cur.rowcount > 0


ACTIONS = {
    create_lead: 0.35,
    advance_lead: 0.58,
    refund_payment: 0.02,
    delete_lost_lead: 0.05,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=5, help="actions per second")
    parser.add_argument("--max-actions", type=int, default=0, help="0 = run forever")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    rng = random.Random(args.seed)
    fake = Faker("en_IN")
    if args.seed is not None:
        fake.seed_instance(args.seed)

    counts = Counter()
    attempts = 0
    with psycopg.connect(DSN, autocommit=True) as conn:
        seed_reference_data(conn, fake, rng)
        try:
            while not args.max_actions or attempts < args.max_actions:
                action = rng.choices(list(ACTIONS), weights=list(ACTIONS.values()))[0]
                with conn.transaction():  # one business action = one transaction
                    done = action(conn, fake, rng)
                attempts += 1
                counts[action.__name__ if done else "skipped"] += 1
                if attempts % 50 == 0:
                    log.info("%s", dict(counts))
                time.sleep(1 / args.rate)
        except KeyboardInterrupt:
            pass
    log.info("Stopped: %s", dict(counts))


if __name__ == "__main__":
    main()
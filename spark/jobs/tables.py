"""Silver table definitions. The first column of each table is its key."""
COMMON = {"created_at": "TIMESTAMP", "updated_at": "TIMESTAMP"}

TABLES = {
    "counsellors": {"counsellor_id": "BIGINT", "name": "STRING", "team": "STRING"},
    "courses": {"course_id": "BIGINT", "name": "STRING", "grade": "STRING",
                "price_paise": "BIGINT"},
    "students": {"student_id": "BIGINT", "name": "STRING", "email": "STRING",
                 "grade": "STRING", "city": "STRING"},
    "leads": {"lead_id": "BIGINT", "student_id": "BIGINT", "course_id": "BIGINT",
              "counsellor_id": "BIGINT", "source": "STRING", "status": "STRING",
              "priority": "STRING"},
    "demo_sessions": {"demo_id": "BIGINT", "lead_id": "BIGINT",
                      "scheduled_at": "TIMESTAMP", "status": "STRING"},
    "enrollments": {"enrollment_id": "BIGINT", "lead_id": "BIGINT",
                    "student_id": "BIGINT", "course_id": "BIGINT",
                    "status": "STRING"},
    "payments": {"payment_id": "BIGINT", "enrollment_id": "BIGINT",
                 "amount_paise": "BIGINT", "method": "STRING", "status": "STRING",
                 "refunded_at": "TIMESTAMP"},
}
TABLES = {name: {**cols, **COMMON} for name, cols in TABLES.items()}

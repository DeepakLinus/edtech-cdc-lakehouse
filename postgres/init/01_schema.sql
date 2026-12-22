CREATE TABLE counsellors (
    counsellor_id BIGSERIAL PRIMARY KEY,
    name          TEXT NOT NULL,
    team          TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE courses (
    course_id   BIGSERIAL PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    grade       INT  NOT NULL,
    price_paise BIGINT NOT NULL CHECK (price_paise > 0),  -- money is never a float
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE students (
    student_id BIGSERIAL PRIMARY KEY,
    name       TEXT NOT NULL,
    email      TEXT NOT NULL UNIQUE,
    grade      INT  NOT NULL,
    city       TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE leads (
    lead_id       BIGSERIAL PRIMARY KEY,
    student_id    BIGINT NOT NULL REFERENCES students,
    course_id     BIGINT NOT NULL REFERENCES courses,
    counsellor_id BIGINT NOT NULL REFERENCES counsellors,
    source        TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'new' CHECK (status IN
                  ('new','contacted','demo_booked','demo_done','enrolled','lost')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE demo_sessions (
    demo_id      BIGSERIAL PRIMARY KEY,
    lead_id      BIGINT NOT NULL REFERENCES leads ON DELETE CASCADE,
    scheduled_at TIMESTAMPTZ NOT NULL,
    status       TEXT NOT NULL DEFAULT 'booked'
                 CHECK (status IN ('booked','done','no_show')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE enrollments (
    enrollment_id BIGSERIAL PRIMARY KEY,
    lead_id       BIGINT NOT NULL UNIQUE REFERENCES leads,
    student_id    BIGINT NOT NULL REFERENCES students,
    course_id     BIGINT NOT NULL REFERENCES courses,
    status        TEXT NOT NULL DEFAULT 'active'
                  CHECK (status IN ('active','cancelled')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    payment_id    BIGSERIAL PRIMARY KEY,
    enrollment_id BIGINT NOT NULL REFERENCES enrollments,
    amount_paise  BIGINT NOT NULL CHECK (amount_paise > 0),
    method        TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'success'
                  CHECK (status IN ('success','refunded')),
    refunded_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_leads_status ON leads (status);

CREATE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- For every table: keep updated_at fresh, and write the full old row to the WAL
-- so that Debezium can fill "before" on updates and deletes.
DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['counsellors','courses','students','leads',
                             'demo_sessions','enrollments','payments']
    LOOP
        EXECUTE format('CREATE TRIGGER trg_updated_at BEFORE UPDATE ON %I
                        FOR EACH ROW EXECUTE FUNCTION set_updated_at()', t);
        EXECUTE format('ALTER TABLE %I REPLICA IDENTITY FULL', t);
    END LOOP;
END $$;
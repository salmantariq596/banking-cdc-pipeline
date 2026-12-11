/*
  060_pii_access.sql: audited access to unmasked PII (R-16, ADR-0015). Idempotent.
  analyst and pii_reader see masked views only (built by dbt). A pii_reader gets stored values one
  record at a time through the functions below, which record who asked, for what and why.
  pii_auditor owns the functions and may read the two PII dimensions (granted by dbt).
*/
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pii_auditor') THEN
        CREATE ROLE pii_auditor NOLOGIN;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS audit.pii_access_log (
    access_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    accessed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    db_user       TEXT        NOT NULL,
    object_name   TEXT        NOT NULL,
    record_id     BIGINT      NOT NULL,
    reason        TEXT        NOT NULL,
    rows_returned INTEGER     NOT NULL
);

GRANT USAGE ON SCHEMA audit, gold TO pii_auditor;
GRANT USAGE ON SCHEMA audit TO pii_reader;
GRANT INSERT ON audit.pii_access_log TO pii_auditor;

-- The log row is part of the caller's transaction, so a rollback removes it. The server log line
-- written by RAISE LOG survives a rollback; it carries no reason text, which could hold PII.
CREATE OR REPLACE FUNCTION audit.read_customer_pii(p_customer_id BIGINT, p_reason TEXT)
RETURNS TABLE (
    customer_id          BIGINT,
    full_name            TEXT,
    email                TEXT,
    phone_number         TEXT,
    national_id          TEXT,
    address              TEXT,
    effective_start_date TIMESTAMPTZ,
    effective_end_date   TIMESTAMPTZ
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_rows INTEGER;
BEGIN
    IF p_customer_id IS NULL OR coalesce(btrim(p_reason), '') = '' THEN
        RAISE EXCEPTION 'a customer id and a reason are required';
    END IF;
    RETURN QUERY
        SELECT c.customer_id, c.full_name, c.email_masked, c.phone_masked, c.national_id_hash,
               c.address_masked, c.effective_start_date, c.effective_end_date
        FROM gold.dim_customer AS c
        WHERE c.customer_id = p_customer_id
        ORDER BY c.effective_start_date;
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    INSERT INTO audit.pii_access_log (db_user, object_name, record_id, reason, rows_returned)
    VALUES (session_user, 'customer', p_customer_id, p_reason, v_rows);
    RAISE LOG 'pii access: user=% object=customer id=%', session_user, p_customer_id;
END
$$;

CREATE OR REPLACE FUNCTION audit.read_account_pii(p_account_id BIGINT, p_reason TEXT)
RETURNS TABLE (account_id BIGINT, account_number TEXT)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_rows INTEGER;
BEGIN
    IF p_account_id IS NULL OR coalesce(btrim(p_reason), '') = '' THEN
        RAISE EXCEPTION 'an account id and a reason are required';
    END IF;
    RETURN QUERY
        SELECT a.account_id, a.account_number_masked
        FROM gold.dim_account AS a
        WHERE a.account_id = p_account_id;
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    INSERT INTO audit.pii_access_log (db_user, object_name, record_id, reason, rows_returned)
    VALUES (session_user, 'account', p_account_id, p_reason, v_rows);
    RAISE LOG 'pii access: user=% object=account id=%', session_user, p_account_id;
END
$$;

ALTER FUNCTION audit.read_customer_pii(BIGINT, TEXT) OWNER TO pii_auditor;
ALTER FUNCTION audit.read_account_pii(BIGINT, TEXT) OWNER TO pii_auditor;
REVOKE ALL ON FUNCTION audit.read_customer_pii(BIGINT, TEXT) FROM PUBLIC;
REVOKE ALL ON FUNCTION audit.read_account_pii(BIGINT, TEXT) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION audit.read_customer_pii(BIGINT, TEXT) TO pii_reader;
GRANT EXECUTE ON FUNCTION audit.read_account_pii(BIGINT, TEXT) TO pii_reader;

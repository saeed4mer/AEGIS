CREATE SCHEMA business;
CREATE SCHEMA audit;

CREATE TABLE business.source (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_id uuid NOT NULL
);

CREATE TABLE business.run_counter (
    run_id uuid PRIMARY KEY,
    last_seq bigint NOT NULL DEFAULT 0 CHECK (last_seq >= 0)
);

CREATE TABLE business.invoice_header (
    run_id uuid NOT NULL REFERENCES business.run_counter,
    seq bigint NOT NULL CHECK (seq > 0),
    invoice_id bigint NOT NULL CHECK (invoice_id > 0),
    revision_id uuid NOT NULL,
    gross bigint NOT NULL CHECK (gross >= 0),
    occurred_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    currency text NOT NULL DEFAULT 'AED' CHECK (currency = 'AED'),
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, revision_id)
);

CREATE TABLE business.invoice_line (
    run_id uuid NOT NULL,
    seq bigint NOT NULL,
    line integer NOT NULL CHECK (line > 0),
    net bigint NOT NULL CHECK (net >= 0),
    PRIMARY KEY (run_id, seq, line),
    FOREIGN KEY (run_id, seq) REFERENCES business.invoice_header
);

CREATE TABLE business.invoice_tax (
    run_id uuid NOT NULL,
    seq bigint NOT NULL,
    tax bigint NOT NULL CHECK (tax >= 0),
    PRIMARY KEY (run_id, seq),
    FOREIGN KEY (run_id, seq) REFERENCES business.invoice_header
);

CREATE TABLE audit.outbox (
    run_id uuid NOT NULL,
    seq bigint NOT NULL,
    request_id uuid NOT NULL,
    revision_id uuid NOT NULL,
    invoice_id bigint NOT NULL,
    gross bigint NOT NULL,
    line_nets bigint[] NOT NULL CHECK (cardinality(line_nets) > 0),
    tax bigint NOT NULL,
    schema_version smallint NOT NULL DEFAULT 1 CHECK (schema_version = 1),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    write_xid xid8 NOT NULL UNIQUE,
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, request_id),
    FOREIGN KEY (run_id, seq) REFERENCES business.invoice_header
);

CREATE VIEW business.run_cut AS
    SELECT run_id, source_id, last_seq
    FROM business.run_counter CROSS JOIN business.source;

CREATE FUNCTION business.write_invoice(
    p_run uuid, p_request uuid, p_revision uuid, p_invoice bigint,
    p_gross bigint, p_lines bigint[], p_tax bigint
) RETURNS TABLE (committed_seq bigint, inserted boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    next_seq bigint;
    prior audit.outbox%ROWTYPE;
    net_total numeric;
BEGIN
    SELECT last_seq INTO STRICT next_seq FROM business.run_counter
        WHERE run_id = p_run FOR UPDATE;

    SELECT * INTO prior FROM audit.outbox WHERE run_id = p_run AND request_id = p_request;
    IF FOUND THEN
        IF ROW(prior.revision_id, prior.invoice_id, prior.gross, prior.line_nets, prior.tax)
            IS DISTINCT FROM ROW(p_revision, p_invoice, p_gross, p_lines, p_tax) THEN
            RAISE EXCEPTION 'request identity already has a different payload' USING ERRCODE = '23505';
        END IF;
        RETURN QUERY SELECT prior.seq, false;
        RETURN;
    END IF;

    IF array_ndims(p_lines) IS DISTINCT FROM 1 OR array_lower(p_lines, 1) IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'expected a nonempty one-dimensional line array' USING ERRCODE = '23514';
    END IF;

    UPDATE business.run_counter SET last_seq = last_seq + 1
        WHERE run_id = p_run RETURNING last_seq INTO next_seq;
    INSERT INTO business.invoice_header (run_id, seq, invoice_id, revision_id, gross)
        VALUES (p_run, next_seq, p_invoice, p_revision, p_gross);
    INSERT INTO business.invoice_line
        SELECT p_run, next_seq, ordinal, net FROM unnest(p_lines) WITH ORDINALITY AS item(net, ordinal);
    INSERT INTO business.invoice_tax VALUES (p_run, next_seq, p_tax);

    SELECT sum(net) INTO net_total FROM business.invoice_line WHERE run_id = p_run AND seq = next_seq;
    IF net_total + p_tax <> p_gross OR net_total <> p_tax::numeric * 20 THEN
        RAISE EXCEPTION 'invoice violates synthetic totals or tax' USING ERRCODE = '23514';
    END IF;

    INSERT INTO audit.outbox (run_id, seq, request_id, revision_id, invoice_id, gross, line_nets, tax, write_xid)
        SELECT h.run_id, h.seq, p_request, h.revision_id, h.invoice_id, h.gross,
               ARRAY(SELECT net FROM business.invoice_line
                     WHERE run_id = h.run_id AND seq = h.seq ORDER BY line),
               t.tax, pg_current_xact_id()
        FROM business.invoice_header h JOIN business.invoice_tax t USING (run_id, seq)
        WHERE h.run_id = p_run AND h.seq = next_seq;
    RETURN QUERY SELECT next_seq, true;
END;
$$;

REVOKE ALL ON FUNCTION business.write_invoice(uuid, uuid, uuid, bigint, bigint, bigint[], bigint) FROM PUBLIC;
GRANT USAGE ON SCHEMA business TO aegis_writer, aegis_auditor, aegis_reader;
GRANT EXECUTE ON FUNCTION business.write_invoice(uuid, uuid, uuid, bigint, bigint, bigint[], bigint) TO aegis_writer;
GRANT SELECT ON business.run_cut TO aegis_auditor, aegis_reader;
GRANT USAGE ON SCHEMA audit TO aegis_auditor;
GRANT SELECT (run_id, seq, request_id, revision_id, invoice_id, gross, line_nets, tax, schema_version, recorded_at)
    ON audit.outbox TO aegis_auditor;
GRANT SELECT ON business.invoice_header, business.invoice_line, business.invoice_tax TO aegis_reader;

-- Admission order only. Authoritative tickets are applied separately by Raft.
CREATE TABLE booking_queue (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id uuid NOT NULL UNIQUE,
    command_type text NOT NULL DEFAULT 'BOOK_TICKET'
        CHECK (command_type IN ('BOOK_TICKET', 'CANCEL_TICKET')),
    intent jsonb NOT NULL,
    result jsonb
);
CREATE INDEX booking_queue_pending ON booking_queue(seq) WHERE result IS NULL;

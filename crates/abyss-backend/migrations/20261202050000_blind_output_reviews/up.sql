CREATE TABLE blind_output_reviews (
    id UUID PRIMARY KEY NOT NULL,
    owner_id UUID NOT NULL,
    a UUID NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    b UUID NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    choice TEXT CHECK (choice IN ('a', 'b', 'tie')),
    CHECK (a <> b)
);
CREATE INDEX blind_output_reviews_a ON blind_output_reviews(a);
CREATE INDEX blind_output_reviews_b ON blind_output_reviews(b);

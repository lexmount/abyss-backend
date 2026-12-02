CREATE TABLE blind_output_reviews (
    id TEXT PRIMARY KEY NOT NULL,
    owner_id TEXT NOT NULL,
    a TEXT NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    b TEXT NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    choice TEXT CHECK (choice IN ('a', 'b', 'tie')),
    CHECK (a <> b)
);
CREATE INDEX blind_output_reviews_a ON blind_output_reviews(a);
CREATE INDEX blind_output_reviews_b ON blind_output_reviews(b);

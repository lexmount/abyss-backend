CREATE TABLE eval_examples (
    position BIGSERIAL PRIMARY KEY,
    user_id UUID NOT NULL,
    submission_id UUID NOT NULL,
    source_event UUID NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    dataset TEXT NOT NULL,
    input TEXT NOT NULL,
    expected TEXT NOT NULL,
    UNIQUE (user_id, submission_id)
);
CREATE INDEX eval_examples_owner_page ON eval_examples(user_id, position DESC);
CREATE INDEX eval_examples_dataset_page ON eval_examples(user_id, dataset, position DESC);

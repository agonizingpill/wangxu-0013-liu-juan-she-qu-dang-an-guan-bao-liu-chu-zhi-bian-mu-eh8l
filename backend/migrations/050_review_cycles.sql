-- Frozen, content-addressed training versions. Every assessment conclusion is
-- bound to exactly one complete training version, never to a moving live table.
CREATE TABLE training_versions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    digest text NOT NULL UNIQUE CHECK (length(digest) = 64),
    example_count integer NOT NULL CHECK (example_count >= 9),
    category_counts jsonb NOT NULL CHECK (jsonb_typeof(category_counts) = 'object'),
    examples jsonb NOT NULL CHECK (jsonb_typeof(examples) = 'array'),
    registered_at timestamptz NOT NULL DEFAULT now()
);

-- Backfill one version for every distinct training snapshot referenced by
-- assessments recorded before versioning existed.
INSERT INTO training_versions (digest, example_count, category_counts, examples)
SELECT DISTINCT a.training_digest,
                a.training_count,
                jsonb_build_object(),
                '[]'::jsonb
FROM catalog_assessments a
ON CONFLICT (digest) DO NOTHING;

ALTER TABLE catalog_assessments
    ADD COLUMN training_version_id bigint REFERENCES training_versions(id);

UPDATE catalog_assessments a
SET training_version_id = v.id
FROM training_versions v
WHERE v.digest = a.training_digest;

ALTER TABLE catalog_assessments
    ALTER COLUMN training_version_id SET NOT NULL;

-- One review slot per box, no matter how many times it is recalculated.
-- Rounds stay in catalog_assessments and stay addressable by their original id.
CREATE TABLE catalog_review_slots (
    accession text PRIMARY KEY REFERENCES archive_boxes(accession),
    current_assessment_id bigint NOT NULL,
    current_category text NOT NULL CHECK (current_category IN ('short', 'extended', 'permanent')),
    current_confidence double precision NOT NULL CHECK (current_confidence BETWEEN 0 AND 1),
    policy text NOT NULL CHECK (policy IN ('minimum_evidence', 'latest_round')),
    training_version_id bigint NOT NULL REFERENCES training_versions(id),
    review_batch_id bigint,
    rounds_count integer NOT NULL DEFAULT 0 CHECK (rounds_count >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (accession, current_assessment_id)
        REFERENCES catalog_assessments (accession, id)
);

-- Backfill one slot per box from its most recent pre-existing assessment.
INSERT INTO catalog_review_slots
    (accession, current_assessment_id, current_category, current_confidence,
     policy, training_version_id, rounds_count, updated_at)
SELECT DISTINCT ON (accession)
    accession, id, category, confidence, 'latest_round', training_version_id, 1, assessed_at
FROM catalog_assessments
ORDER BY accession, id DESC
ON CONFLICT (accession) DO NOTHING;

-- Monthly review batches. The natural key makes re-submission idempotent.
CREATE TABLE review_batches (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_ref text NOT NULL UNIQUE CHECK (length(batch_ref) BETWEEN 3 AND 64),
    target_month date NOT NULL,
    rounds integer NOT NULL CHECK (rounds BETWEEN 1 AND 10),
    policy text NOT NULL CHECK (policy IN ('minimum_evidence', 'latest_round')),
    requested_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);

-- One row per box per batch. Resuming a batch finds these rows and never
-- creates extra slots or duplicate rounds.
CREATE TABLE review_batch_boxes (
    batch_id bigint NOT NULL REFERENCES review_batches(id) ON DELETE CASCADE,
    accession text NOT NULL REFERENCES archive_boxes(accession),
    position integer NOT NULL CHECK (position >= 0),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'in_progress', 'completed', 'failed')),
    failure_reason text,
    processed_at timestamptz,
    PRIMARY KEY (batch_id, accession)
);
CREATE INDEX review_batch_pending ON review_batch_boxes (batch_id, position)
    WHERE status IN ('pending', 'in_progress');

CREATE TABLE review_batch_rounds (
    batch_id bigint NOT NULL,
    accession text NOT NULL,
    round_no integer NOT NULL CHECK (round_no >= 1),
    assessment_id bigint NOT NULL,
    PRIMARY KEY (batch_id, accession, round_no),
    FOREIGN KEY (batch_id, accession)
        REFERENCES review_batch_boxes (batch_id, accession) ON DELETE CASCADE,
    FOREIGN KEY (accession, assessment_id)
        REFERENCES catalog_assessments (accession, id)
);
CREATE INDEX review_batch_rounds_box ON review_batch_rounds (batch_id, accession);
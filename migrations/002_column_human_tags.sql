-- phlo-catalog step 2: column tags and classification set by people.
-- Kept apart from the pushed values in catalog.columns, so a push never
-- overwrites them; NULL means "no human value".
ALTER TABLE catalog.annotations ADD COLUMN IF NOT EXISTS tags TEXT[];
ALTER TABLE catalog.annotations ADD COLUMN IF NOT EXISTS classification TEXT;

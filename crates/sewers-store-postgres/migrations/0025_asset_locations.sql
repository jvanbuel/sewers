-- Where an asset lives, as its producing DAG or asset file declared it:
-- its claim, which no other asset's may overlap. NULL when not declared.
ALTER TABLE assets ADD COLUMN location TEXT;

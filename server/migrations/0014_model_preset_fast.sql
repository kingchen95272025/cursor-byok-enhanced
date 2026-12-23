-- Per-model default Fast preset edited in the bridge console. NULL keeps the
-- computed default (fast=false); 'true' / 'false' pins the default variant's
-- Fast toggle.
ALTER TABLE model_configs ADD COLUMN preset_fast TEXT;

-- Per-model default variant presets edited in the bridge console. NULL keeps
-- the computed default (context follows the declared window, effort "high").
ALTER TABLE model_configs ADD COLUMN preset_context TEXT;
ALTER TABLE model_configs ADD COLUMN preset_effort TEXT;

-- Seed initial watermark row into etl_watermarks if not already present.
INSERT INTO etl_watermarks
VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
ON CONFLICT (dataset) DO NOTHING;

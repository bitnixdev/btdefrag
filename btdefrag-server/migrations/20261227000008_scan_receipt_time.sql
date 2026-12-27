-- Age starts at publication in this lease. Old receipts have no timestamp
-- until replay revalidates them. This clock never controls eligibility.
ALTER TABLE scan_ready ADD COLUMN staged_at_us INTEGER;

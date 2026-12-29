-- The live tests of Postgres changes, as supabase-swift's
-- `key_value_storage` table: the anon role may read and write every row,
-- through PostgREST and under row level security, and the
-- `supabase_realtime` publication sends its changes. Without
-- `REPLICA IDENTITY FULL`, and under row level security, the old record of
-- a change holds only the primary key.
CREATE TABLE public.rust_postgres_changes (
    id text PRIMARY KEY,
    value text
);

ALTER TABLE public.rust_postgres_changes ENABLE ROW LEVEL SECURITY;

CREATE POLICY "rust postgres changes: every operation"
ON public.rust_postgres_changes
FOR ALL
TO anon
USING (true)
WITH CHECK (true);

-- Row level security does not stand in for the grants.
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.rust_postgres_changes TO anon;

ALTER PUBLICATION supabase_realtime ADD TABLE public.rust_postgres_changes;

-- The live tests of private channels, as supabase-swift's
-- `realtime_private_channels` migration: the `authenticated` role may read
-- and write the topics that start with `rust-private:`, and no role may use
-- any other private topic, so an anon join of `rust-private-denied` is
-- refused.
CREATE POLICY "rust private channels: read"
ON realtime.messages
FOR SELECT
TO authenticated
USING (realtime.topic() LIKE 'rust-private:%');

CREATE POLICY "rust private channels: write"
ON realtime.messages
FOR INSERT
TO authenticated
WITH CHECK (realtime.topic() LIKE 'rust-private:%');

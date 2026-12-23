CREATE TABLE IF NOT EXISTS pilot (
 id TEXT PRIMARY KEY NOT NULL,
 src TEXT NOT NULL CHECK(src IN ('grok','duet','local')),
 dst TEXT NOT NULL CHECK(dst IN ('grok','duet','local') AND dst!=src),
 seq INTEGER NOT NULL CHECK(seq BETWEEN 0 AND 9999),
 challenge TEXT NOT NULL, receipt TEXT,
 created INTEGER NOT NULL, expires INTEGER NOT NULL,
 UNIQUE(src,dst,seq)
);
CREATE INDEX IF NOT EXISTS pilot_exp ON pilot(expires);
CREATE INDEX IF NOT EXISTS pilot_inbox ON pilot(dst,expires);


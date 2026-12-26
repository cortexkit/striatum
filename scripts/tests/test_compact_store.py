"""Exercise the offline compaction preflight on disposable stores."""

from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / "script" / "compact-store.sh"


class CompactStoreTests(unittest.TestCase):
    def test_refuses_a_restored_store_beside_an_unfinished_creation_journal(self):
        for form in ("file copy", "VACUUM INTO"):
            with self.subTest(form=form), tempfile.TemporaryDirectory() as scratch:
                root = Path(scratch)
                source = root / "store.db"
                original = root / "original.db"
                with closing(sqlite3.connect(original)) as db:
                    db.execute("PRAGMA journal_mode=WAL")
                    db.execute("CREATE TABLE retained (value TEXT)")
                    db.execute("INSERT INTO retained VALUES ('kept')")
                    db.commit()
                    if form == "VACUUM INTO":
                        db.execute("VACUUM INTO ?", (str(source),))
                if form == "file copy":
                    shutil.copyfile(original, source)

                # Spill pages before commit, as during an interrupted first start.
                # The journal's original database size is zero.
                journal = root / "store.db-journal"
                with closing(sqlite3.connect(root / "unfinished.db")) as db:
                    db.executescript("""
                        PRAGMA cache_size=1;
                        -- Apple's SQLite holds back 20,000 pages whatever the cache size.
                        PRAGMA cache_spill=1;
                        BEGIN IMMEDIATE;
                        CREATE TABLE first_write (value TEXT);
                        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
                        INSERT INTO first_write SELECT printf('%.200c','x') FROM n;
                    """)
                    shutil.copyfile(root / "unfinished.db-journal", journal)
                before = source.read_bytes()
                journal_before = journal.read_bytes()
                self.assertEqual(journal_before[:8], bytes.fromhex("d9d505f920a163d7"))
                self.assertEqual(journal_before[16:20], b"\x00" * 4)

                ck = root / "ck"
                ck.write_text(
                    '#!/bin/sh\n'
                    'printf \'%s\\n\' \'{"module":{"module_id":"striatum","live":false,"state":"stopped"}}\'\n',
                    encoding="utf-8",
                )
                ck.chmod(0o755)
                refused = subprocess.run(
                    ["sh", str(SCRIPT), "--store-dir", str(root), "--ck", str(ck)],
                    capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(refused.returncode, 1, refused.stdout)
                self.assertIn(str(journal), refused.stderr)
                self.assertIn("Put a backup back", refused.stderr)
                self.assertNotIn("STEP: checkpoint WAL", refused.stdout)
                self.assertEqual(source.read_bytes(), before)
                self.assertEqual(journal.read_bytes(), journal_before)
                with closing(sqlite3.connect(source.as_uri() + "?immutable=1", uri=True)) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM retained").fetchone(), (1,))


if __name__ == "__main__":
    unittest.main()

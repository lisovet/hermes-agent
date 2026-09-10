"""A hot WAL database must produce one stable snapshot without stopping writers."""
import sqlite3


def test_safe_copy_keeps_start_snapshot_while_wal_writer_commits(tmp_path, monkeypatch):
    from hermes_cli import backup as backup_mod

    source = tmp_path / "hot.db"
    destination = tmp_path / "snapshot.db"
    real_connect = sqlite3.connect
    writer = real_connect(source)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("CREATE TABLE generation (value INTEGER)")
    writer.execute("INSERT INTO generation VALUES (0)")
    writer.execute("CREATE TABLE payload (value BLOB)")
    writer.executemany("INSERT INTO payload VALUES (zeroblob(8192))", [()] * 512)
    writer.commit()
    commits = []

    class ConcurrentSource(sqlite3.Connection):
        def backup(self, target, *, pages, progress, sleep):
            def concurrent_progress(status, remaining, total):
                if remaining and len(commits) < 40:
                    writer.execute("UPDATE generation SET value=value+1")
                    writer.commit()
                    commits.append(True)
                progress(status, remaining, total)

            return super().backup(target, pages=pages, progress=concurrent_progress, sleep=sleep)

    def connect(database, *args, **kwargs):
        if str(database).startswith("file:"):
            kwargs["factory"] = ConcurrentSource
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(backup_mod.sqlite3, "connect", connect)
    try:
        assert backup_mod._safe_copy_db(source, destination)
        assert len(commits) > 1  # The real WAL writer committed between backup steps.
        with real_connect(destination) as copied:
            assert copied.execute("SELECT value FROM generation").fetchone()[0] == 0
            assert copied.execute("SELECT count(*) FROM payload").fetchone()[0] == 512
            assert copied.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        writer.close()

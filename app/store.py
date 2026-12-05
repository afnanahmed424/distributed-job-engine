import sqlite3


class Store:
    def __init__(self, path=":memory:"):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS processed_keys (key TEXT PRIMARY KEY, result TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, data TEXT)")
        self.db.commit()

    def is_processed(self, key):
        row = self.db.execute("SELECT key FROM processed_keys WHERE key = ?", (key,)).fetchone()
        return row is not None

    def mark_processed(self, key, result):
        try:
            self.db.execute("INSERT INTO processed_keys (key, result) VALUES (?, ?)", (key, str(result)))
            self.db.commit()
            return True
        except sqlite3.IntegrityError:
            return False

    def save_event(self, event):
        self.db.execute("INSERT INTO events (name, data) VALUES (?, ?)", (event["event"], str(event["data"])))
        self.db.commit()

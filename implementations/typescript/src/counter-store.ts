import { DatabaseSync, type StatementSync } from 'node:sqlite';

export class CounterStore {
    readonly #database: DatabaseSync;
    readonly #readRevision: StatementSync;
    readonly #advance: StatementSync;
    #rollbackFailed = false;

    constructor(path: string) {
        const database = new DatabaseSync(path, { timeout: 100 });
        try {
            const backing = database.prepare('PRAGMA database_list').get();
            const mode = database.prepare('PRAGMA journal_mode = DELETE').get();
            if (!backing?.file || mode?.journal_mode !== 'delete') {
                throw new Error('The mutation proof requires a file-backed SQLite database with a rollback journal');
            }
            database.exec('PRAGMA synchronous = EXTRA; PRAGMA fullfsync = ON;');
            if (database.prepare('PRAGMA synchronous').get()?.synchronous !== 3
                || database.prepare('PRAGMA fullfsync').get()?.fullfsync !== 1) {
                throw new Error('SQLite did not accept the mutation proof durability settings');
            }
            database.exec(`
                CREATE TABLE IF NOT EXISTS poem_counter (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    revision INTEGER NOT NULL CHECK (revision >= 0)
                ) STRICT;
                INSERT INTO poem_counter (id, revision) VALUES (1, 0)
                    ON CONFLICT (id) DO NOTHING;
            `);
            this.#readRevision = database.prepare('SELECT revision FROM poem_counter WHERE id = 1');
            this.#readRevision.setReadBigInts(true);
            this.#advance = database.prepare('UPDATE poem_counter SET revision = revision + 1 WHERE id = 1');
            this.#database = database;
        } catch (error) {
            database.close();
            throw error;
        }
    }

    read(): bigint {
        if (this.#rollbackFailed) {
            throw new Error('The mutation store is unavailable after a rollback failure');
        }
        const row = this.#readRevision.get();
        if (typeof row?.revision !== 'bigint' || row.revision < 0n) {
            throw new Error('The mutation store has no valid counter revision');
        }
        return row.revision;
    }

    increment(): bigint {
        if (this.#rollbackFailed) {
            throw new Error('The mutation store is unavailable after a rollback failure');
        }
        const database = this.#database;
        database.exec('BEGIN IMMEDIATE');
        try {
            this.#advance.run();
            const revision = this.read();
            database.exec('COMMIT');
            return revision;
        } catch (error) {
            // SQLite may already have rolled back a failed transaction.
            if (database.isTransaction) {
                try {
                    database.exec('ROLLBACK');
                } catch (rollbackError) {
                    this.#rollbackFailed = true;
                    throw new AggregateError([error, rollbackError], 'The mutation and its rollback failed');
                }
            }
            throw error;
        }
    }

    close(): void {
        if (this.#database.isOpen) {
            this.#database.close();
        }
    }
}

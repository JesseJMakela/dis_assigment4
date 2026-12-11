# Assignment 4 – SQL + NoSQL with replication

A small web app that stores sales transactions in **PostgreSQL** (SQL, relational table) and
**MongoDB** (NoSQL, document store).

## Run

```
docker compose up -d            # starts PostgreSQL and MongoDB
pip install -r requirements.txt
python app.py                   # open http://localhost:5000
```

Click **Reset & load CSV into databases** on the dashboard to load the data.

## Data split

The CSV has 18,045 rows; 45 duplicate `Transaction_ID`s are removed, leaving 18,000 records:

| Part | Records | Stored in |
|------|---------|-----------|
| 1/3  | 6,000   | PostgreSQL only |
| 1/3  | 6,000   | MongoDB only |
| 1/3  | 6,000   | both (PostgreSQL = primary, MongoDB = replica) |

## Features

- **Search** by transaction ID, customer name, product, city or order status, in all
  databases at once or in PostgreSQL / MongoDB individually. Each result shows where it is stored.
- **Modify**: open a record, change any field or delete the record. The change goes to the
  database(s) that hold the record.
- **Replication**:
  - Primary-copy replication for the shared third: PostgreSQL is the primary, MongoDB is the replica.
  - Every change to a shared record is written to PostgreSQL **together with** an entry in the
    `replication_log` table, in one transaction.
  - The log entry is then applied to MongoDB and marked `done`. If MongoDB cannot be reached, the
    entry stays `pending` and is re-sent in order on the next sync.
  - The dashboard can simulate a broken link to the replica, send pending changes, run a
    consistency check over all shared records, and repair the replica from the primary.

## Files

- `app.py` – the whole program (database access, loading, search, modification, replication, web routes)
- `templates/` – HTML pages
- `docker-compose.yml` – the two databases

## AI declaration

This project was made with the help of an AI assistant, Claude (Anthropic), used through Claude Code.
The AI wrote the program code, this README and the demo video (an automated browser recording
with captions). I set the requirements, made the design choices (web front end, video content)
and approved the plan. I am responsible for the submitted work.

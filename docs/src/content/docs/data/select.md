---
title: S3 Select
description: Run a SQL query against one CSV, JSON or Parquet object and get back only the rows you need.
---

S3 Select runs a SQL query on one object inside objelith and sends back only the result. Use it
to pull the errors out of a large log file, or to count rows, without downloading the whole file.
Query engines such as Spark and Trino can also push filters down to S3 Select.

## Query a file

```sh
mc mb local/logs
printf 'time,status,path,ms\n2026-12-01T10:00:00Z,200,/a,12\n2026-12-01T10:00:01Z,500,/b,950\n2026-12-01T10:00:02Z,404,/c,3\n2026-12-01T10:00:03Z,500,/d,1200\n' > requests.csv
mc cp requests.csv local/logs/requests.csv
mc sql --csv-input 'fh=USE' --query "SELECT path, ms FROM S3Object WHERE status = '500'" local/logs/requests.csv
```

```text
/b,950
/d,1200
```

`fh=USE` reads the first line as column names. CSV values are text, so cast them to compare
numbers:

```sh
mc sql --csv-input 'fh=USE' --query "SELECT COUNT(*), AVG(CAST(ms AS INT)) FROM S3Object s WHERE CAST(s.ms AS INT) > 10" local/logs/requests.csv
```

Gzipped files and JSON lines work too, and results can come back as JSON:

```sh
gzip -k requests.csv
mc cp requests.csv.gz local/logs/requests.csv.gz
mc sql --compression GZIP --csv-input 'fh=USE' --json-output 'rd=\n' --query "SELECT * FROM S3Object LIMIT 2" local/logs/requests.csv.gz
printf '{"user":"ana","bytes":120}\n{"user":"bo","bytes":9000}\n' > events.json
mc cp events.json local/logs/events.json
mc sql --json-input 'type=lines' --query "SELECT s.user FROM S3Object s WHERE s.bytes > 1000" local/logs/events.json
```

From code, use the SDK's `SelectObjectContent` call, such as boto3's `select_object_content`.
A user needs `s3:GetObject` on the object to query it.

## Formats

| Input | Options |
|---|---|
| CSV | header line used, ignored or absent; one-character field delimiter; quote character; comment lines. Records end in `\n` or `\r\n`. Gzip or none. |
| JSON | one document, or one value per line. Gzip or none. |
| Parquet | flat schemas. Columns may be uncompressed, Snappy or gzip. |

Results come back as CSV or JSON.

## SQL

objelith supports the S3 Select dialect:

- `SELECT *`, columns, expressions and aliases. Positional columns `_1`, `_2` when a CSV file has
  no header.
- `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`.
- `FROM S3Object`, with an alias, and `S3Object[*]` for the elements of a JSON array.
- `WHERE` with comparisons, `AND`, `OR`, `NOT`, `LIKE`, `IN`, `BETWEEN`, `IS NULL`, arithmetic and
  `||`.
- `CAST` to integer, float, decimal, string and boolean types.
- `LOWER`, `UPPER`, `TRIM`, `CHAR_LENGTH`, `SUBSTRING`, `COALESCE` and `NULLIF`.
- `LIMIT`, and paths into nested JSON such as `s.a.b` and `s.tags[0]`.

Not supported: `GROUP BY`, `ORDER BY`, `HAVING`, `DISTINCT`, `JOIN`, subqueries, and date and
time functions. A query that uses them is refused:

```sh
mc sql --csv-input 'fh=USE' --query "SELECT status, COUNT(*) FROM S3Object GROUP BY status" local/logs/requests.csv   # fails: GROUP BY is not supported
```

## Limits

- One record is at most 1 MiB.
- The `ScanRange` parameter is not supported. Each query reads the whole object.
- Encrypted objects can be queried. For SSE-C objects, send the key with the request.

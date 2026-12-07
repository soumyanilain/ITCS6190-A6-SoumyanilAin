# Assignment #6: Report

**Name:** Soumyanil Ain  
**Student ID:** 801488534  
**Email:** sain@charlotte.edu

---

## Seed and day

Seed used for `datagen.py`: 801488534

Your day for query 3: 2026-09-15

Account used (own account on the free plan, or Learner Lab): my own AWS account (us-east-1, N. Virginia)

---

## The Glue job

The two lines printed by the job on Glue (Run details, Cloudwatch logs, Output logs):

```
trips written: 60000   zone_daily rows: 750
total revenue: 1106130.94
```

![Glue run](screenshots/1_glue_run.png)
![S3 partitions](screenshots/2_s3_partitions.png)

Duration of the run, number of workers, and your estimate of what the run cost (Glue bills
per DPU-hour; a G.1X worker is 1 DPU; look up the current price for `us-east-1`):

The run took 2 min 12 s (about 132 seconds) on 2 G.1X workers, so 2 DPUs. Glue reported
0.073611 DPU-hours for the run. Glue for Spark costs $0.44 per DPU-hour in us-east-1, billed
per second with a 1-minute minimum, so the run cost about 0.073611 × $0.44 = **$0.032**,
roughly 3 cents.

In the hands-ons you started a Spark cluster with Docker before every job. What did you
have to start or manage here, and what did Glue do for you? Name one thing you give up in
exchange.

In the hands-ons I had to bring the cluster up myself every time: `docker compose up` for the
master and the workers, wait until they were up, get the data into the containers, run
`spark-submit` from inside the master, and shut it all down afterwards. Here I didn't start or
manage any machine. I put the two files in S3, created a role, and told Glue which script to
run, the worker type and the number of workers. Glue started the Spark driver and executors,
ran the script, sent the output to CloudWatch, released everything when the job finished, and
only billed the seconds it ran. What I give up is control. The Spark version comes with the
Glue version, I can't get onto the workers or tune the cluster beyond worker type and count,
and every run has a startup delay and costs money, while my local cluster let me rerun and
debug as often as I wanted for free.

## Catalog and Athena

![Tables](screenshots/3_tables.png)
![Query 3](screenshots/4_athena_q3.png)

Size of `raw/` and size of `processed/` in S3 (Calculate total size):

`raw/`: 3.4 MB in 3 objects (the two CSV files, plus the empty `raw/` folder object the console
creates with Create folder). `processed/`: 1.8 MB in 31 objects (30 Parquet files for `trips`,
one per day, and 1 for `zone_daily`). The Parquet output is about half the size of the CSV it
came from, even though every trip gained four columns (zone name, borough, pickup hour, fare
per km), because Parquet is compressed and stores repeated values like `payment_type` and
`borough` once per column chunk.

The result of each query is in `results/`. One sentence on what each result tells you, and
its Data scanned:

- Query 1: Airport is the top zone by revenue ($151,373.47 from 5,777 trips) even though
  Midtown had more trips (5,819), because of the airport premium. Downtown, Midtown, Market
  and Southport complete the top five. Data scanned: 6.26 KB.
- Query 2: Card is the most common payment (30,046 trips, $549,848.79), then app (23,964) and
  cash (5,990), but cash has the highest average fare ($19.51 against about $18.30), which is
  the $1 cash surcharge showing up. Data scanned: 286.54 KB.
- Query 3: On 2026-09-15 the busiest pickup hour is different in every borough (Central at
  1 AM with 23 trips, East at 8 AM with 17, North at 5 AM with 26, South at 8 PM with 29, West
  at 11 AM with 24). With only about 2,000 trips that day spread over 5 boroughs and 24 hours,
  these peaks are small and mostly random. Data scanned: 2.26 KB, because Athena only read the
  folder of that one day.

The experiment: Data scanned by the sum of fares over all trips, and by the same sum for
your day only. Explain the difference: what did the job do that makes it possible, and how
does Athena use it?

The sum over all trips (1,106,130.94, the same as the job's total revenue) scanned 269.29 KB.
The sum for 2026-09-15 only (37,626.51, from 2,042 trips) scanned 9.11 KB, about 30 times
less, which is one day out of thirty. The job wrote `trips` with `partitionBy("pickup_date")`,
so each day is in its own S3 folder (`pickup_date=2026-09-15/` and so on). The crawler saw
these folders and registered `pickup_date` as a partition key of the `trips` table. When a
query filters on a partition key, Athena uses the catalog to pick the folders that can match
and never opens the other 29 (partition pruning). In both queries Athena also reads only the
`fare` column of each Parquet file, not the other twelve, which is why even the full-month
sum scans much less than the 1.8 MB of the table.

Athena bills by data scanned. Give two reasons why these queries would cost more on the
original CSV file than on your Parquet tables.

1. CSV is stored row by row. To get the fares, Athena has to read every byte of every line,
   all nine columns. Parquet stores each column separately, so Athena reads only the columns
   the query uses (`fare`, or `payment_type` and `fare`) and skips the rest. The columns are
   also compressed and encoded, so even a full read is smaller (3.4 MB of CSV against 1.8 MB
   of Parquet with more columns).
2. The CSV is a single file with no partitions, so a filter on the date can't skip anything:
   query 3 and the one-day sum would read all 60,000 trips to find the 2,042 from my day. On
   the partitioned table they read one folder out of thirty (9.11 KB instead of 269.29 KB).

At this size the bill is actually the same, since Athena charges a minimum of 10 MB per query
($5 per TB, so a tiny fraction of a cent). The difference only shows on the bill with real
data volumes, but the Data scanned numbers already show it.

## Security

The role used `AmazonS3FullAccess`. Write the IAM policy (JSON) that would give the job only
what it needs: read `raw/`, write `processed/`, in your bucket only.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListRawAndProcessedOnly",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::ridecity-801488534",
      "Condition": {
        "StringLike": { "s3:prefix": ["raw", "raw/*", "processed", "processed/*"] }
      }
    },
    {
      "Sid": "ReadRaw",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::ridecity-801488534/raw/*"
    },
    {
      "Sid": "WriteProcessed",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::ridecity-801488534/processed/*"
    }
  ]
}
```

This replaces `AmazonS3FullAccess` only; `AWSGlueServiceRole` stays attached for the logs, the
Data Catalog and the `aws-glue-assets` bucket that holds the script. The job needs to list the
two prefixes and read `raw/`. On `processed/` it needs `PutObject` to write, `DeleteObject`
because `mode("overwrite")` removes the previous output and the commit step cleans up its
temporary files, and `GetObject` because the crawler uses the same role and reads the Parquet
files to infer the schema. Nothing outside the bucket, and no bucket-level actions like
deleting the bucket or changing its policy.

## Cleanup

![Cleanup](screenshots/5_cleanup.png)

What you deleted, in order:

1. The Glue job `ridecity-a6`
2. The crawler `ridecity-crawler`
3. The database `ridecity_db`, with its tables `trips` and `zone_daily`
4. The bucket `ridecity-801488534` (emptied first: `raw/`, `processed/`, `athena-results/`)
5. The bucket `aws-glue-assets-852756186315-us-east-1` that Glue created for the script and its logs (emptied first)
6. The IAM role `ridecity-glue-role`

## Problems

Any error you hit on AWS and how you fixed it, or "none":

No errors: the job, the crawler and all five queries succeeded on the first run. The only
snags were finding things in the newer console. The Output logs link sits below the visible
part of the Run details panel, so I had to scroll that panel down. The Glue menu also has no
Databases entry anymore, so I found the two tables through Catalog explorer instead.

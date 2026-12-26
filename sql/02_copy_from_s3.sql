-- Loads every yearly CSV under s3://<BUCKET>/raw/ into the raw table.
-- Replace <BUCKET> and <ACCOUNT_ID> first. The IAM role must be associated with the
-- Redshift Serverless namespace and allow s3:GetObject / s3:ListBucket (e.g. AmazonS3ReadOnlyAccess).
--
-- TRUNCATE first: the pipeline does full reloads, so loading on top of existing rows duplicates them.
TRUNCATE TABLE chicago_raw.crimes;

COPY chicago_raw.crimes
FROM 's3://<BUCKET>/raw/'
IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/redshift-s3-role'
CSV
IGNOREHEADER 1
BLANKSASNULL
EMPTYASNULL
REGION 'us-east-1';

-- Sanity check
SELECT year, COUNT(*) AS records
FROM chicago_raw.crimes
GROUP BY year
ORDER BY year;

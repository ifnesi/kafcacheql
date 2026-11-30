-- Record counts and offset bounds per partition
SELECT _partition, count(*) AS records, min(_offset) AS first_offset, max(_offset) AS last_offset
FROM ${1:table} GROUP BY _partition;

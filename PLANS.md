## Correctness

- Atomic writes: `DynamoUtil::transaction` covers single-item objects of one table. Open: partitioned and batch-optimized objects, several tables in one transaction, the `ext` graph operations.
- Consistent reads accross API network (lambda invocation) boundaries.

## Optimization

- `raw_batch_delete_partition`: Alternate page fetch & batch deletes, to avoid allocating entire Vec of IDs in memory, and skip ID deduplication.

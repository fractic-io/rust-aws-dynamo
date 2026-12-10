# fractic-aws-dynamo

Typed DynamoDB access: the `dynamo_object!` schema macro (`PkSk` ids, id and
nesting logic, materialized attributes, `MaybeCommitted*` scaffolding),
`DynamoUtil` (get, query, batch, conditional updates, transactions,
consistent reads, sort maintenance), `DynamoCtxView`, and the extensions
built on the util: object-graph operations (`Manage*`), ingress types,
bundle export and import, `query_generic!`.

- `src/hdr/mod.rs` is the public interface: it lists every name a client can
  import, and `lib.rs` re-exports it at the crate root. Code can move behind
  it freely; a name added, renamed or removed there changes the interface.
- `README.md` is also the crate's rustdoc front page, and its examples run
  as doctests.
- Every stored object of its consumers goes through this crate: a change to
  id generation, serialization or query semantics can corrupt data. Document
  the migration and verify against sandbox data before merging.
- New generic operations are methods on `DynamoUtil` in
  `src/util/<concern>.rs`; object-graph behaviour goes to `src/ext/`,
  schema-level features to `src/schema/`. `PLANS.md` lists known correctness
  and optimisation work.

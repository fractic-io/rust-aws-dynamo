# fractic-aws-dynamo

Typed access to a DynamoDB table that holds many kinds of object. Each kind
is declared once with `dynamo_object!`, which fixes how its ids are generated
and where it is placed relative to its parent. `DynamoUtil` then creates,
reads, queries, updates and deletes objects of that type, one at a time, in
batches or in a transaction.

## Use

The table has a string partition key named `pk` and a string sort key named
`sk`. A `PkSk` holds both and is the id of an object; it serialises as the
string `"pk|sk"`.

### Declaring an object

```rust
use fractic_aws_dynamo::{dynamo_object, IdLogic, NestingLogic};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct AuthorData {
    pub name: String,
    pub country: Option<String>,
}
dynamo_object!(Author, AuthorData, "AUTHOR", IdLogic::UuidV4, NestingLogic::Root);

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct BookData {
    pub title: String,
}
dynamo_object!(
    Book,
    BookData,
    "BOOK",
    IdLogic::UuidV4,
    NestingLogic::InlineChildOf("AUTHOR")
);
```

The macro defines `Author` with the fields `id: PkSk`, `data: AuthorData` and
`auto_fields: AutoFields`, and implements `DynamoObject` for it. Its expansion
derives `Serialize` and `Deserialize`, so both names must be in scope. The
data type needs the five derives shown. A field that a stored item may lack
must be an `Option` or carry `#[serde(default)]`, because parsing an item
fails when any other field is missing.

`IdLogic` decides the last segment of the sort key:

| `IdLogic` | Segment | For |
| --- | --- | --- |
| `UuidV4` | `LABEL#<uuid>` | most objects |
| `UuidV7` | `LABEL#<uuid>` | objects whose ids should sort by creation time |
| `Singleton` | `@LABEL` | one object per parent, which a create overwrites |
| `IndexedSingleton(key_fn)` | `@LABEL[<key>]` | one object per parent and key, the key taken from the data |
| `SingletonExt`, `IndexedSingletonExt(key_fn)` | as above | the same for objects larger than one DynamoDB item, which are split over several items; they cannot be updated, only created again |
| `BatchOptimized { batch_size }` | `LABEL#<index>` | many small objects stored `batch_size` to an item, replaced as a whole with `batch_replace_all_ordered` and read with queries |

`NestingLogic` decides where that segment goes:

| `NestingLogic` | `pk` | `sk` |
| --- | --- | --- |
| `Root` | `ROOT` | the segment |
| `TopLevelChildOf(label)`, `TopLevelChildOfAny` | the parent's `sk` | the segment |
| `InlineChildOf(label)`, `InlineChildOfAny` | the parent's `pk` | the parent's `sk`, then the segment |

With a label, creating the object under a parent of another type is an error.
An inline child is stored in its parent's partition with the parent's sort key
as a prefix, so one `query_generic` reads a parent together with its children.
Every `Root` object is in the partition `ROOT`, which becomes a hot partition
when root objects are read or written often.

`phantom_object!` declares a type that is never stored and only serves as a
parent, to place children under an id the application builds itself.

### Reading and writing

```rust,no_run
# use fractic_aws_dynamo::{dynamo_object, IdLogic, NestingLogic};
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Serialize, Deserialize, Clone, Default)]
# pub struct AuthorData { pub name: String, pub country: Option<String> }
# dynamo_object!(Author, AuthorData, "AUTHOR", IdLogic::UuidV4, NestingLogic::Root);
# #[derive(Debug, Serialize, Deserialize, Clone, Default)]
# pub struct BookData { pub title: String }
# dynamo_object!(Book, BookData, "BOOK", IdLogic::UuidV4, NestingLogic::InlineChildOf("AUTHOR"));
use fractic_aws_dynamo::{DynamoCtxView, DynamoObject, DynamoQuery, DynamoUtil, PkSk};
use fractic_server_error::ServerError;

async fn example(ctx: &dyn DynamoCtxView) -> Result<(), ServerError> {
    let dynamo = DynamoUtil::new(ctx, "library").await?;

    // Create: the parent's id goes in, the new object with its id comes out.
    let author_data = AuthorData { name: "Ursula".into(), country: None };
    let mut author: Author = dynamo.create_item(PkSk::root(), author_data).await?;
    let book_data = BookData { title: "The Dispossessed".into() };
    let book: Book = dynamo.create_item(author.id(), book_data).await?;

    // Read one object, all children of a type, or the result of a key query.
    let found: Option<Author> = dynamo.get_item(author.id().clone()).await?;
    let books: Vec<Book> = dynamo.query_all(author.id()).await?;
    let same: Vec<Book> = dynamo
        .query(DynamoQuery::pk(author.pk()).sk_begins_with(author.sk()))
        .await?;

    // Update writes every field of the object.
    author.data.country = Some("US".into());
    dynamo.update_item(&author).await?;

    dynamo.delete_item::<Book>(book.id().clone()).await?;
    # let _ = (found, books, same);
    Ok(())
}
```

- A field that is `None` is not stored, and `update_item` removes it from the
  item. Attributes the type does not declare are left as they are.
- `update_item` returns an error when the item does not exist.
  `update_item_with_conditions` also checks `UpdateCondition`s, and
  `UpdateCondition::unchanged_since(&object)`, captured before the object is
  changed, makes the update fail when the item was written in between.
- A typed query returns only the items that carry the type's label and skips
  the other items its key condition matches. `DynamoGenericQuery` with
  `query_generic` returns the raw items of every type.
- Creates and updates write `created_at` and `updated_at`, and a create
  writes `sort` and `ttl` when it is given them. The four are read with the
  accessors of `DynamoObject` (`created_at()`, …) and are left out when the
  object is serialised.
- Query results are ordered by `sort`, and items without one come last.
  `create_item_ordered` sets it from a `DynamoInsertPosition`, which reads
  the existing children first; `IdLogic::UuidV7` orders by creation time
  without that read.
- `DynamoQuery::gsi` and `DynamoQuery::lsi` query a secondary index described
  by an `IndexConfig`.

### Transactions

```rust,no_run
# use fractic_aws_dynamo::{dynamo_object, IdLogic, NestingLogic};
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Serialize, Deserialize, Clone, Default)]
# pub struct AuthorData { pub name: String, pub book_count: u32 }
# dynamo_object!(Author, AuthorData, "AUTHOR", IdLogic::UuidV4, NestingLogic::Root);
# #[derive(Debug, Serialize, Deserialize, Clone, Default)]
# pub struct BookData { pub title: String }
# dynamo_object!(Book, BookData, "BOOK", IdLogic::UuidV4, NestingLogic::InlineChildOf("AUTHOR"));
use fractic_aws_dynamo::{
    DynamoObject, DynamoTransactionOutcome, DynamoUtil, FailedCondition, UpdateCondition,
};
use fractic_server_error::ServerError;

async fn add_book(dynamo: &DynamoUtil, mut author: Author) -> Result<(), ServerError> {
    let unchanged = UpdateCondition::unchanged_since(&author);
    author.data.book_count += 1;

    let mut transaction = dynamo.transaction();
    let book: Book =
        transaction.create_item(author.id(), BookData { title: "Lavinia".into() })?;
    transaction.update_item_with_conditions(&author, vec![unchanged])?;

    match dynamo.transact_write(transaction).await? {
        DynamoTransactionOutcome::Committed => println!("created {}", book.id()),
        DynamoTransactionOutcome::Cancelled(cancellation) => {
            if let FailedCondition::Existing(current) =
                cancellation.failed_condition::<Author>(author.id())?
            {
                println!("the author changed to {:?}", current.data);
            }
        }
    }
    Ok(())
}
```

The writes are applied together or not at all. A failed condition, or another
request writing one of the same items at that moment, is the outcome
`Cancelled`, not an error. An error leaves the outcome unknown, because a
request that timed out may still have committed. A transaction holds at most
100 writes, no two of them to the same item, and cannot contain `*Ext` or
`BatchOptimized` objects.

### Context

`DynamoUtil::new` takes a `DynamoCtxView`, which a context declared with
`define_ctx!` from `fractic-context` implements when it lists the view:

```rust,no_run
use fractic_aws_dynamo::DynamoUtil;
use fractic_context::define_ctx;

define_ctx!(
    name: Ctx,
    env {
        DYNAMO_REGION: String,
    },
    secrets {},
    deps {},
    views {
        fractic_aws_dynamo::DynamoCtxView,
    }
);

#[tokio::main]
async fn main() -> Result<(), fractic_server_error::ServerError> {
    let ctx = Ctx::init().await?;
    let dynamo = DynamoUtil::new(&*ctx, "library").await?;
    # let _ = dynamo;
    Ok(())
}
```

The view reads the environment variable `DYNAMO_REGION` and holds two
dependencies, which every `DynamoUtil` built from the same context shares:

- `DynamoBackend`, the trait every call to DynamoDB goes through. The default
  is an `aws_sdk_dynamodb::Client` for that region with the credentials of
  the AWS default provider chain.
- `DynamoConsistencyOverlay`, which remembers the writes made through the
  context for `DEFAULT_CONSISTENCY_OVERLAY_RETENTION`. A query with
  `.consistent_read()` on a global secondary index, which DynamoDB can only
  read eventually consistently, is corrected with them. Writes from other
  processes are not seen this way.

### Testing

`MockDynamoBackend` is a `mockall` mock of `DynamoBackend`. The fields of
`DynamoUtil` are public, so a test builds one around the mock. The
expectations take and return the types of `aws-sdk-dynamodb`.

```rust
# use fractic_aws_dynamo::{dynamo_object, IdLogic, NestingLogic};
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Serialize, Deserialize, Clone, Default)]
# pub struct AuthorData { pub name: String }
# dynamo_object!(Author, AuthorData, "AUTHOR", IdLogic::UuidV4, NestingLogic::Root);
use std::sync::Arc;

use aws_sdk_dynamodb::operation::put_item::PutItemOutput;
use fractic_aws_dynamo::{
    DynamoObject, DynamoUtil, InMemoryDynamoConsistencyOverlay, MockDynamoBackend, PkSk,
};

# #[tokio::main]
# async fn main() -> Result<(), fractic_server_error::ServerError> {
let mut backend = MockDynamoBackend::new();
backend
    .expect_put_item()
    .withf(|table, item| table == "library" && item.contains_key("name"))
    .returning(|_, _| Ok(PutItemOutput::builder().build()));

let dynamo = DynamoUtil {
    backend: Arc::new(backend),
    consistency_overlay: Arc::new(InMemoryDynamoConsistencyOverlay::default()),
    table: "library".into(),
};

let author: Author = dynamo
    .create_item(PkSk::root(), AuthorData { name: "Ursula".into() })
    .await?;
assert!(author.sk().starts_with("AUTHOR#"));
# Ok(())
# }
```

A context declared with `define_ctx!` also has, in the test builds of the
crate that declares it, `override_dynamo_backend` and
`override_dynamo_consistency_overlay`. They replace the two dependencies for
code that builds its `DynamoUtil` from the context.

### Extensions

Three layers are built on `DynamoUtil`:

- **Object graphs.** `ManageRootUnordered<O>`, `ManageChildOrdered<O>` and
  the other `Manage*` types each wrap a `DynamoUtil` for one object type and
  offer only the operations that fit its id logic and its place in the tree
  (`add`, `set`, `query_all`, `delete_recursive`, …). A method that takes a
  parent accepts only a type that implements the marker `ParentOf<O>`. The
  application implements `DynamoCrudAlgorithms`, which says how an object is
  deleted with its descendants.
- **Ingress.** Types for request payloads in which an object may arrive in
  more than one form. `PassOrFetch<O>` deserialises from the object or from
  its id and resolves to the object, fetching it when needed; `RefOrFetch`
  can also be built from a reference and resolves to one. The
  `PassFetchOrCreate…` and `RefFetchOrCreate…` types also accept `{"create": …}`
  with the data of a new object, which `resolve` creates.
  `PassFetchOrCreate::prepare` returns a `CreatePlan` instead: a reserved id and
  the data, written later with `create`.
- **Bundling.** `Bundler::export` copies an object and its stored descendants
  into a `DynamoBundle`, a serialisable snapshot. `Bundler::import` writes a
  bundle back as an `ImportMode` says: `Merge` upserts it at its original
  place, `Replace` also removes what the bundle no longer holds there, and
  `New` creates it as a distinct object. Which object types and references a
  bundle may hold is declared in a `DynamoBundlePolicy`, in
  `DynamoCrudAlgorithms::bundle_policy`; by default no type is allowed.

## Status

Beta. The interface is the crate root: every public name is imported as
`fractic_aws_dynamo::<Name>`. It can still change between versions.

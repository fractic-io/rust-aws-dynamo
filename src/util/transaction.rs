use aws_sdk_dynamodb::{
    operation::transact_write_items::TransactWriteItemsError,
    types::{AttributeValue, CancellationReason, Delete, Put, TransactWriteItem, Update},
};
use fractic_core::collection;
use fractic_server_error::ServerError;

use crate::{
    errors::{DynamoCalloutError, DynamoInvalidExtIdUsage, DynamoInvalidOperation},
    schema::{materialization::validate_materialized_storage, DynamoObject, PkSk},
};

use super::{
    collapse_helpers::is_partitioned_id_logic, conditional_update_plan,
    id_relations::validate_object_id, new_item_map, reject_batch_optimized_ids,
    reject_phantom_objects, set_object_fields, CreateOptions, DynamoMap, DynamoUtil,
    UpdateCondition,
};

// Definitions.
// ----------------------------------------------------------------------------

/// The most writes DynamoDB accepts in one transaction.
const MAX_TRANSACTION_WRITES: usize = 100;

/// Writes that DynamoDB applies all together or not at all. Build one with
/// [`DynamoUtil::transaction`], add writes to it and apply it with
/// [`DynamoUtil::transact_write`]. No two writes may touch the same item.
///
/// Partitioned (`*Ext`) and batch-optimized objects cannot take part, because
/// one of their objects spans several items.
pub struct DynamoTransaction {
    table: String,
    writes: Vec<TransactWriteItem>,
    puts: Vec<DynamoMap>,
    updates: Vec<PkSk>,
    deletes: Vec<PkSk>,
}

/// How [`DynamoUtil::transact_write`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DynamoTransactionOutcome {
    /// Every write was applied.
    Committed,
    /// No write was applied, because a write's condition did not hold or
    /// another request was writing one of the same items at the same time.
    /// Read the items again before deciding whether to retry.
    Cancelled,
}

// Public interface.
// ----------------------------------------------------------------------------

impl DynamoUtil {
    /// Starts an empty transaction on this table.
    pub fn transaction(&self) -> DynamoTransaction {
        DynamoTransaction {
            table: self.table.clone(),
            writes: Vec::new(),
            puts: Vec::new(),
            updates: Vec::new(),
            deletes: Vec::new(),
        }
    }

    /// Applies every write of `transaction` atomically (`TransactWriteItems`).
    ///
    /// A cancellation by a failed condition or a conflicting request is an
    /// outcome, not an error; any other failure is an error.
    pub async fn transact_write(
        &self,
        transaction: DynamoTransaction,
    ) -> Result<DynamoTransactionOutcome, ServerError> {
        let DynamoTransaction {
            writes,
            puts,
            updates,
            deletes,
            ..
        } = transaction;
        if writes.is_empty() {
            return Ok(DynamoTransactionOutcome::Committed);
        }
        if writes.len() > MAX_TRANSACTION_WRITES {
            return Err(DynamoInvalidOperation::new(&format!(
                "a transaction holds at most {MAX_TRANSACTION_WRITES} writes, got {}",
                writes.len()
            )));
        }
        match self.backend.transact_write_items(writes).await {
            Ok(_) => {}
            Err(e) => {
                return match e.into_service_error() {
                    TransactWriteItemsError::TransactionCanceledException(cancelled)
                        if is_retryable_cancellation(cancelled.cancellation_reasons()) =>
                    {
                        Ok(DynamoTransactionOutcome::Cancelled)
                    }
                    other => Err(DynamoCalloutError::with_debug(&other)),
                };
            }
        }

        for item in puts {
            self.consistency_overlay.record_put(&self.table, item);
        }
        for id in deletes {
            self.consistency_overlay.record_delete(&self.table, id);
        }
        // TransactWriteItems does not return the items it updated, so the
        // overlay gets them from a consistent read, which finds no item that
        // was deleted since. The writes have committed by now, so a failed
        // read only leaves the updated items out of the overlay: an error here
        // would tell the caller that the transaction did not commit.
        if let Ok(mut items) = self.raw_batch_get_ids(updates.clone(), None, true).await {
            for id in updates {
                let key = key_of(&id);
                match items.iter().position(|item| {
                    key.iter()
                        .all(|(name, value)| item.get(name) == Some(value))
                }) {
                    Some(found) => self
                        .consistency_overlay
                        .record_put(&self.table, items.swap_remove(found)),
                    None => self.consistency_overlay.record_delete(&self.table, id),
                }
            }
        }
        Ok(DynamoTransactionOutcome::Committed)
    }
}

impl DynamoTransaction {
    /// Creates a new item, replacing any item with the same ID, as
    /// [`DynamoUtil::create_item`] does.
    pub fn create_item<T: DynamoObject>(
        &mut self,
        parent_id: &PkSk,
        data: T::Data,
    ) -> Result<T, ServerError> {
        self.create_item_opt(parent_id, data, CreateOptions::default())
    }

    /// Creates a new item, replacing any item with the same ID, as
    /// [`DynamoUtil::create_item_opt`] does.
    pub fn create_item_opt<T: DynamoObject>(
        &mut self,
        parent_id: &PkSk,
        data: T::Data,
        options: CreateOptions<T>,
    ) -> Result<T, ServerError> {
        self.put::<T>(parent_id, data, options, None)
    }

    /// Creates a new item, and cancels the transaction if an item with the
    /// same ID exists.
    pub fn create_item_if_absent<T: DynamoObject>(
        &mut self,
        parent_id: &PkSk,
        data: T::Data,
    ) -> Result<T, ServerError> {
        self.put::<T>(
            parent_id,
            data,
            CreateOptions::default(),
            Some(DynamoUtil::ITEM_DOES_NOT_EXIST_CONDITION),
        )
    }

    /// Writes every field of an existing object, and cancels the transaction
    /// if the object does not exist or a condition does not hold, as
    /// [`DynamoUtil::update_item_with_conditions`] does.
    pub fn update_item_with_conditions<T: DynamoObject>(
        &mut self,
        object: &T,
        conditions: Vec<UpdateCondition<T>>,
    ) -> Result<(), ServerError> {
        reject_multi_item_objects::<T>()?;
        let mut update = conditional_update_plan::<T>(conditions)?;
        set_object_fields::<T>(object, &mut update)?;
        let expression = update.into_expression::<T>();
        let write = Update::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(object.id())))
            .update_expression(expression.update)
            .condition_expression(expression.condition)
            .set_expression_attribute_names(Some(expression.names))
            .set_expression_attribute_values(Some(expression.values))
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.writes
            .push(TransactWriteItem::builder().update(write).build());
        self.updates.push(object.id().clone());
        Ok(())
    }

    /// Deletes an item if it exists, as [`DynamoUtil::delete_item`] does.
    pub fn delete_item<T: DynamoObject>(&mut self, id: PkSk) -> Result<(), ServerError> {
        reject_multi_item_objects::<T>()?;
        validate_object_id::<T>(&id)?;
        let write = Delete::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(&id)))
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.writes
            .push(TransactWriteItem::builder().delete(write).build());
        self.deletes.push(id);
        Ok(())
    }
}

// Internal.
// ----------------------------------------------------------------------------

impl DynamoTransaction {
    fn put<T: DynamoObject>(
        &mut self,
        parent_id: &PkSk,
        data: T::Data,
        options: CreateOptions<T>,
        condition: Option<&str>,
    ) -> Result<T, ServerError> {
        reject_multi_item_objects::<T>()?;
        validate_materialized_storage::<T>()?;
        let (id, sort, ttl) = options.resolve(parent_id, &data)?;
        let map = new_item_map::<T>(&id, &data, sort, ttl)?;
        let write = Put::builder()
            .table_name(&self.table)
            .set_item(Some(map.clone()))
            .set_condition_expression(condition.map(str::to_string))
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.writes
            .push(TransactWriteItem::builder().put(write).build());
        self.puts.push(map);
        Ok(T::new(id, data))
    }
}

// Helpers.
// ----------------------------------------------------------------------------

fn reject_multi_item_objects<T: DynamoObject>() -> Result<(), ServerError> {
    reject_phantom_objects::<T>()?;
    reject_batch_optimized_ids::<T>()?;
    if is_partitioned_id_logic::<T>() {
        return Err(DynamoInvalidExtIdUsage::new());
    }
    Ok(())
}

fn key_of(id: &PkSk) -> DynamoMap {
    collection! {
        "pk".to_string() => AttributeValue::S(id.pk.clone()),
        "sk".to_string() => AttributeValue::S(id.sk.clone()),
    }
}

/// DynamoDB gives one reason per write: `None` for a write that was fine,
/// `ConditionalCheckFailed` and `TransactionConflict` for the outcomes a
/// caller handles by reading again. Any other reason is a failure, and so is
/// a cancellation that came without reasons.
fn is_retryable_cancellation(reasons: &[CancellationReason]) -> bool {
    !reasons.is_empty()
        && reasons.iter().all(|reason| {
            matches!(
                reason.code(),
                None | Some("None") | Some("ConditionalCheckFailed") | Some("TransactionConflict")
            )
        })
}

// Tests.
// ----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    #![allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]

    use std::{borrow::Cow, sync::Arc};

    use aws_sdk_dynamodb::{
        config::http::HttpResponse,
        error::SdkError,
        operation::{
            batch_get_item::{BatchGetItemError, BatchGetItemOutput},
            transact_write_items::{TransactWriteItemsError, TransactWriteItemsOutput},
        },
        types::{error::TransactionCanceledException, AttributeValue, CancellationReason},
    };
    use aws_smithy_types::body::SdkBody;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::{
        context::test_ctx::TestCtx,
        dynamo_object,
        schema::{AutoFields, IdLogic, NestingLogic, Timestamp},
        util::{
            backend::MockDynamoBackend,
            consistency_overlay::{
                DynamoConsistencyOverlay, InMemoryDynamoConsistencyOverlay, OverlayMutation,
            },
        },
    };

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct ClaimData {
        owner: Option<String>,
    }
    dynamo_object!(
        Claim,
        ClaimData,
        "CLAIM",
        IdLogic::Singleton,
        NestingLogic::Root
    );

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct GrantData {
        key: String,
    }
    dynamo_object!(
        Grant,
        GrantData,
        "GRANT",
        IdLogic::IndexedSingleton(Box::new(|data: &GrantData| Cow::Borrowed(&data.key))),
        NestingLogic::Root
    );

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct PartitionedData {
        payload: String,
    }
    dynamo_object!(
        Partitioned,
        PartitionedData,
        "PART",
        IdLogic::SingletonExt,
        NestingLogic::Root
    );

    async fn build_util(
        backend: MockDynamoBackend,
    ) -> (DynamoUtil, Arc<InMemoryDynamoConsistencyOverlay>) {
        let ctx = TestCtx::init_test("mock-region".to_string());
        ctx.override_dynamo_backend(Arc::new(backend)).await;
        let overlay = Arc::new(InMemoryDynamoConsistencyOverlay::default());
        ctx.override_dynamo_consistency_overlay(overlay.clone())
            .await;
        (DynamoUtil::new(&*ctx, "my_table").await.unwrap(), overlay)
    }

    fn cancelled(codes: &[&str]) -> SdkError<TransactWriteItemsError, HttpResponse> {
        SdkError::service_error(
            TransactWriteItemsError::TransactionCanceledException(
                TransactionCanceledException::builder()
                    .set_cancellation_reasons(Some(
                        codes
                            .iter()
                            .map(|code| CancellationReason::builder().code(*code).build())
                            .collect(),
                    ))
                    .build(),
            ),
            HttpResponse::new(400.try_into().unwrap(), SdkBody::empty()),
        )
    }

    fn claim(owner: &str) -> Claim {
        Claim {
            id: PkSk {
                pk: "ROOT".to_string(),
                sk: "@CLAIM".to_string(),
            },
            data: ClaimData {
                owner: Some(owner.to_string()),
            },
            auto_fields: AutoFields {
                updated_at: Some(Timestamp {
                    seconds: 1_725_000_000,
                    nanos: 1,
                }),
                ..Default::default()
            },
        }
    }

    #[tokio::test]
    async fn test_transact_write_sends_every_write_and_records_the_overlay() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_transact_write_items()
            .times(1)
            .withf(|items| {
                let [create, create_if_absent, update, delete] = items.as_slice() else {
                    return false;
                };
                let create = create.put().unwrap();
                let create_if_absent = create_if_absent.put().unwrap();
                let update = update.update().unwrap();
                let delete = delete.delete().unwrap();
                create.table_name() == "my_table"
                    && create.condition_expression().is_none()
                    && create.item().get("sk") == Some(&AttributeValue::S("@GRANT[a]".into()))
                    && create.item().contains_key("created_at")
                    && create_if_absent.condition_expression() == Some("attribute_not_exists(pk)")
                    && create_if_absent.item().get("owner")
                        == Some(&AttributeValue::S("alice".into()))
                    && update.condition_expression().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains(":unchanged_updated_at_string")
                    })
                    && update
                        .expression_attribute_values()
                        .unwrap()
                        .values()
                        .any(|value| value == &AttributeValue::S("bob".into()))
                    && delete.key().get("sk") == Some(&AttributeValue::S("@GRANT[b]".into()))
            })
            .returning(|_| Ok(TransactWriteItemsOutput::builder().build()));
        backend
            .expect_batch_get_item()
            .times(1)
            .withf(|_, keys, _, consistent| {
                *consistent
                    && keys.len() == 1
                    && keys[0].get("sk") == Some(&AttributeValue::S("@CLAIM".into()))
            })
            .returning(|_, keys, _, _| {
                let mut item = keys[0].clone();
                item.insert("owner".to_string(), AttributeValue::S("bob".into()));
                Ok(BatchGetItemOutput::builder()
                    .set_responses(Some(
                        [("my_table".to_string(), vec![item])].into_iter().collect(),
                    ))
                    .build())
            });
        let (util, overlay) = build_util(backend).await;

        let mut transaction = util.transaction();
        let grant = transaction
            .create_item::<Grant>(PkSk::root(), GrantData { key: "a".into() })
            .unwrap();
        transaction
            .create_item_if_absent::<Claim>(
                PkSk::root(),
                ClaimData {
                    owner: Some("alice".into()),
                },
            )
            .unwrap();
        let before = claim("alice");
        let mut after = before.clone();
        after.data.owner = Some("bob".into());
        transaction
            .update_item_with_conditions(&after, vec![UpdateCondition::unchanged_since(&before)])
            .unwrap();
        transaction
            .delete_item::<Grant>(PkSk {
                pk: "ROOT".into(),
                sk: "@GRANT[b]".into(),
            })
            .unwrap();

        assert_eq!(
            util.transact_write(transaction).await.unwrap(),
            DynamoTransactionOutcome::Committed
        );
        assert_eq!(grant.id.sk, "@GRANT[a]");
        let recorded = overlay.snapshot("my_table");
        let recorded_put = |sk: &str| {
            recorded.iter().find_map(|mutation| match mutation {
                OverlayMutation::Put { id, item } if id.sk == sk => Some(item.clone()),
                _ => None,
            })
        };
        assert!(recorded_put("@GRANT[a]").is_some());
        assert_eq!(
            recorded_put("@CLAIM").unwrap().get("owner"),
            Some(&AttributeValue::S("bob".into()))
        );
        assert!(recorded.iter().any(
            |mutation| matches!(mutation, OverlayMutation::Delete(id) if id.sk == "@GRANT[b]")
        ));
    }

    #[tokio::test]
    async fn test_transact_write_reports_a_failed_condition_or_conflict_as_cancelled() {
        for codes in [
            &["None", "ConditionalCheckFailed"][..],
            &["TransactionConflict", "None"][..],
        ] {
            let mut backend = MockDynamoBackend::new();
            let codes_owned = codes.to_vec();
            backend
                .expect_transact_write_items()
                .returning(move |_| Err(cancelled(&codes_owned)));
            let (util, overlay) = build_util(backend).await;
            let mut transaction = util.transaction();
            transaction
                .create_item::<Grant>(PkSk::root(), GrantData { key: "a".into() })
                .unwrap();
            transaction
                .create_item_if_absent::<Claim>(PkSk::root(), ClaimData::default())
                .unwrap();

            assert_eq!(
                util.transact_write(transaction).await.unwrap(),
                DynamoTransactionOutcome::Cancelled
            );
            assert!(overlay.snapshot("my_table").is_empty());
        }
    }

    #[tokio::test]
    async fn test_transact_write_returns_other_cancellations_as_errors() {
        for codes in [&["ThrottlingError"][..], &[][..]] {
            let mut backend = MockDynamoBackend::new();
            let codes_owned = codes.to_vec();
            backend
                .expect_transact_write_items()
                .returning(move |_| Err(cancelled(&codes_owned)));
            let (util, _) = build_util(backend).await;
            let mut transaction = util.transaction();
            transaction
                .create_item::<Grant>(PkSk::root(), GrantData { key: "a".into() })
                .unwrap();

            assert!(util.transact_write(transaction).await.is_err());
        }
    }

    #[tokio::test]
    async fn test_committed_transaction_stays_committed_whatever_the_overlay_read_finds() {
        // The read fails, or finds the updated item deleted since.
        for read_fails in [true, false] {
            let mut backend = MockDynamoBackend::new();
            backend
                .expect_transact_write_items()
                .returning(|_| Ok(TransactWriteItemsOutput::builder().build()));
            backend
                .expect_batch_get_item()
                .returning(move |_, _, _, _| {
                    if read_fails {
                        Err(SdkError::service_error(
                            BatchGetItemError::unhandled("read failed"),
                            HttpResponse::new(500.try_into().unwrap(), SdkBody::empty()),
                        ))
                    } else {
                        Ok(BatchGetItemOutput::builder()
                            .set_responses(Some(
                                [("my_table".to_string(), Vec::new())].into_iter().collect(),
                            ))
                            .build())
                    }
                });
            let (util, overlay) = build_util(backend).await;
            let mut transaction = util.transaction();
            let before = claim("alice");
            transaction
                .update_item_with_conditions(
                    &before,
                    vec![UpdateCondition::unchanged_since(&before)],
                )
                .unwrap();

            assert_eq!(
                util.transact_write(transaction).await.unwrap(),
                DynamoTransactionOutcome::Committed
            );
            let recorded = overlay.snapshot("my_table");
            if read_fails {
                assert!(recorded.is_empty());
            } else {
                assert!(matches!(
                    recorded.as_slice(),
                    [OverlayMutation::Delete(id)] if id.sk == "@CLAIM"
                ));
            }
        }
    }

    #[tokio::test]
    async fn test_empty_transaction_commits_without_a_call() {
        let (util, _) = build_util(MockDynamoBackend::new()).await;
        assert_eq!(
            util.transact_write(util.transaction()).await.unwrap(),
            DynamoTransactionOutcome::Committed
        );
    }

    #[tokio::test]
    async fn test_transaction_rejects_more_writes_than_dynamo_accepts() {
        let (util, _) = build_util(MockDynamoBackend::new()).await;
        let mut transaction = util.transaction();
        for i in 0..=MAX_TRANSACTION_WRITES {
            transaction
                .create_item::<Grant>(PkSk::root(), GrantData { key: i.to_string() })
                .unwrap();
        }
        assert!(util.transact_write(transaction).await.is_err());
    }

    #[tokio::test]
    async fn test_transaction_rejects_partitioned_objects() {
        let (util, _) = build_util(MockDynamoBackend::new()).await;
        let mut transaction = util.transaction();
        assert!(transaction
            .create_item::<Partitioned>(PkSk::root(), PartitionedData::default())
            .is_err());
        assert!(transaction
            .delete_item::<Partitioned>(PkSk {
                pk: "ROOT".into(),
                sk: "@PART".into(),
            })
            .is_err());
    }
}

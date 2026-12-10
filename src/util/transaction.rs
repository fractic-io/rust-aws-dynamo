use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::{
    operation::transact_write_items::TransactWriteItemsError,
    types::{
        AttributeValue, CancellationReason, ConditionCheck, Delete, Put,
        ReturnValuesOnConditionCheckFailure, TransactWriteItem, Update,
    },
};
use fractic_core::collection;
use fractic_server_error::ServerError;

use crate::{
    errors::{DynamoCalloutError, DynamoInvalidExtIdUsage, DynamoInvalidOperation},
    schema::{
        item_deserialization::parse_dynamo_map, materialization::validate_materialized_storage,
        DynamoObject, PkSk,
    },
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
    /// The table that writes go to.
    table: String,
    requests: Vec<TransactWriteItem>,
    /// What each request does, in the order of `requests`.
    targets: Vec<WriteTarget>,
    /// Whether a commit reads the items it updated, for the consistency
    /// overlay.
    reads_back_updates: bool,
}

/// How [`DynamoUtil::transact_write`] ended.
#[derive(Debug, Clone, PartialEq)]
pub enum DynamoTransactionOutcome {
    /// Every write was applied.
    Committed,
    /// No write was applied, because a write's condition did not hold or
    /// another request was writing one of the same items at the same time.
    Cancelled(DynamoCancellation),
}

/// What DynamoDB said about the items of a cancelled transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct DynamoCancellation {
    /// The ID of each item whose write failed its condition, and the item as
    /// it stood then (`None` when it did not exist).
    failed_conditions: Vec<(PkSk, Option<DynamoMap>)>,
}

/// What a cancelled transaction says about one of its items.
#[derive(Debug, Clone, PartialEq)]
pub enum FailedCondition<T> {
    /// The condition of the item's write failed on the item as it stood,
    /// which is this.
    Existing(T),
    /// The condition of the item's write failed because the item did not
    /// exist.
    Missing,
    /// The condition of the item's write held, or the transaction has no
    /// write to the item. The item's state is unknown: another write's
    /// condition, or a request writing the same items at the same time,
    /// cancelled the transaction.
    NotFailed,
}

// Public interface.
// ----------------------------------------------------------------------------

impl DynamoUtil {
    /// Starts an empty transaction on this table.
    pub fn transaction(&self) -> DynamoTransaction {
        DynamoTransaction {
            table: self.table.clone(),
            requests: Vec::new(),
            targets: Vec::new(),
            reads_back_updates: true,
        }
    }

    /// Applies every write of `transaction` atomically (`TransactWriteItems`).
    ///
    /// A cancellation by a failed condition or a conflicting request is an
    /// outcome, not an error; any other failure is an error.
    ///
    /// An error does not mean that nothing was written. When the request
    /// times out or the connection drops, the outcome is unknown and the
    /// transaction may have committed. A caller that tries again after an
    /// error therefore builds the transaction so that a second run finds the
    /// first: a condition on one of its items that the first run made false.
    pub async fn transact_write(
        &self,
        transaction: DynamoTransaction,
    ) -> Result<DynamoTransactionOutcome, ServerError> {
        let DynamoTransaction {
            requests,
            targets,
            reads_back_updates,
            ..
        } = transaction;
        if requests.is_empty() {
            return Ok(DynamoTransactionOutcome::Committed);
        }
        if requests.len() > MAX_TRANSACTION_WRITES {
            return Err(DynamoInvalidOperation::new(&format!(
                "a transaction holds at most {MAX_TRANSACTION_WRITES} writes, got {}",
                requests.len()
            )));
        }
        if let Err(e) = self.backend.transact_write_items(requests).await {
            return match e.into_service_error() {
                TransactWriteItemsError::TransactionCanceledException(cancelled)
                    if is_retryable_cancellation(cancelled.cancellation_reasons()) =>
                {
                    Ok(DynamoTransactionOutcome::Cancelled(
                        DynamoCancellation::new(
                            targets,
                            cancelled.cancellation_reasons.unwrap_or_default(),
                        ),
                    ))
                }
                other => Err(DynamoCalloutError::with_debug(&other)),
            };
        }
        // The writes have committed, so nothing after this point may return
        // an error: the caller would take it for a transaction that may not
        // have committed.
        self.record_committed(targets, reads_back_updates).await;
        Ok(DynamoTransactionOutcome::Committed)
    }
}

impl DynamoTransaction {
    /// Leaves the items this transaction updates out of the consistency
    /// overlay, which saves the read that fetches them after the commit
    /// (`TransactWriteItems` does not return them). For a transaction whose
    /// updated items no index query reads soon after. Created and deleted
    /// items are recorded either way.
    pub fn without_update_readback(mut self) -> Self {
        self.reads_back_updates = false;
        self
    }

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
        self.create_item_if_absent_opt(parent_id, data, CreateOptions::default())
    }

    /// Creates a new item with `options`, and cancels the transaction if an
    /// item with the same ID exists.
    pub fn create_item_if_absent_opt<T: DynamoObject>(
        &mut self,
        parent_id: &PkSk,
        data: T::Data,
        options: CreateOptions<T>,
    ) -> Result<T, ServerError> {
        self.put::<T>(
            parent_id,
            data,
            options,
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
        let request = Update::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(object.id())))
            .update_expression(expression.update)
            .condition_expression(expression.condition)
            .set_expression_attribute_names(non_empty(expression.names))
            .set_expression_attribute_values(non_empty(expression.values))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.push(
            TransactWriteItem::builder().update(request).build(),
            object.id().clone(),
            WriteEffect::Update,
        )
    }

    /// Writes nothing to the item, and cancels the transaction if it does not
    /// exist or a condition does not hold: the other writes then depend on an
    /// item they leave as it is.
    pub fn check_item<T: DynamoObject>(
        &mut self,
        id: &PkSk,
        conditions: Vec<UpdateCondition<T>>,
    ) -> Result<(), ServerError> {
        reject_multi_item_objects::<T>()?;
        validate_object_id::<T>(id)?;
        let expression = conditional_update_plan::<T>(conditions)?.into_expression::<T>();
        let request = ConditionCheck::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(id)))
            .condition_expression(expression.condition)
            .set_expression_attribute_names(non_empty(expression.names))
            .set_expression_attribute_values(non_empty(expression.values))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.push(
            TransactWriteItem::builder()
                .condition_check(request)
                .build(),
            id.clone(),
            WriteEffect::Check,
        )
    }

    /// Deletes an item if it exists, as [`DynamoUtil::delete_item`] does.
    pub fn delete_item<T: DynamoObject>(&mut self, id: PkSk) -> Result<(), ServerError> {
        reject_multi_item_objects::<T>()?;
        validate_object_id::<T>(&id)?;
        let request = Delete::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(&id)))
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.push(
            TransactWriteItem::builder().delete(request).build(),
            id,
            WriteEffect::Delete,
        )
    }

    /// Deletes an item, and cancels the transaction if the item does not
    /// exist or a condition does not hold.
    pub fn delete_item_with_conditions<T: DynamoObject>(
        &mut self,
        id: PkSk,
        conditions: Vec<UpdateCondition<T>>,
    ) -> Result<(), ServerError> {
        reject_multi_item_objects::<T>()?;
        validate_object_id::<T>(&id)?;
        let expression = conditional_update_plan::<T>(conditions)?.into_expression::<T>();
        let request = Delete::builder()
            .table_name(&self.table)
            .set_key(Some(key_of(&id)))
            .condition_expression(expression.condition)
            .set_expression_attribute_names(non_empty(expression.names))
            .set_expression_attribute_values(non_empty(expression.values))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.push(
            TransactWriteItem::builder().delete(request).build(),
            id,
            WriteEffect::Delete,
        )
    }
}

impl DynamoCancellation {
    /// Whether the condition of the write to the item `id` failed, and on
    /// which state of the item.
    pub fn failed_condition<T: DynamoObject>(
        &self,
        id: &PkSk,
    ) -> Result<FailedCondition<T>, ServerError> {
        Ok(
            match self
                .failed_conditions
                .iter()
                .find(|(failed, _)| failed == id)
            {
                Some((_, Some(item))) => FailedCondition::Existing(parse_dynamo_map::<T>(item)?),
                Some((_, None)) => FailedCondition::Missing,
                None => FailedCondition::NotFailed,
            },
        )
    }
}

// Internal.
// ----------------------------------------------------------------------------

/// The item a request writes or checks, and what a commit does to it.
struct WriteTarget {
    table: String,
    id: PkSk,
    effect: WriteEffect,
}

enum WriteEffect {
    /// The item becomes this map.
    Put(DynamoMap),
    /// The item changes in a way only reading it shows.
    Update,
    Delete,
    Check,
}

impl DynamoUtil {
    /// Records a committed transaction's writes in the consistency overlay.
    ///
    /// TransactWriteItems does not return the items it updated, so the overlay
    /// gets them from a consistent read, which finds no item that was deleted
    /// since. A failed read leaves the updated items out of the overlay, and
    /// so does `reads_back_updates` being off.
    async fn record_committed(&self, targets: Vec<WriteTarget>, reads_back_updates: bool) {
        let mut updated = BTreeMap::<String, Vec<PkSk>>::new();
        for WriteTarget { table, id, effect } in targets {
            match effect {
                WriteEffect::Put(item) => self.consistency_overlay.record_put(&table, item),
                WriteEffect::Delete => self.consistency_overlay.record_delete(&table, id),
                WriteEffect::Update => updated.entry(table).or_default().push(id),
                WriteEffect::Check => {}
            }
        }
        if !reads_back_updates {
            return;
        }
        for (table, ids) in updated {
            let Ok(mut items) = self
                .batch_get_ids_in_table(&table, ids.clone(), None, true)
                .await
            else {
                continue;
            };
            for id in ids {
                let key = key_of(&id);
                match items.iter().position(|item| {
                    key.iter()
                        .all(|(name, value)| item.get(name) == Some(value))
                }) {
                    Some(found) => self
                        .consistency_overlay
                        .record_put(&table, items.swap_remove(found)),
                    None => self.consistency_overlay.record_delete(&table, id),
                }
            }
        }
    }
}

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
        let mut request = Put::builder()
            .table_name(&self.table)
            .set_item(Some(map.clone()));
        if let Some(condition) = condition {
            request = request
                .condition_expression(condition)
                .return_values_on_condition_check_failure(
                    ReturnValuesOnConditionCheckFailure::AllOld,
                );
        }
        let request = request
            .build()
            .map_err(|e| DynamoCalloutError::with_debug(&e))?;
        self.push(
            TransactWriteItem::builder().put(request).build(),
            id.clone(),
            WriteEffect::Put(map),
        )?;
        Ok(T::new(id, data))
    }

    fn push(
        &mut self,
        request: TransactWriteItem,
        id: PkSk,
        effect: WriteEffect,
    ) -> Result<(), ServerError> {
        if self
            .targets
            .iter()
            .any(|target| target.table == self.table && target.id == id)
        {
            return Err(DynamoInvalidOperation::new(&format!(
                "a transaction may touch the item {id} only once"
            )));
        }
        self.requests.push(request);
        self.targets.push(WriteTarget {
            table: self.table.clone(),
            id,
            effect,
        });
        Ok(())
    }
}

impl DynamoCancellation {
    /// `reasons` holds DynamoDB's reason for each request, in the order of
    /// `targets`.
    fn new(targets: Vec<WriteTarget>, reasons: Vec<CancellationReason>) -> Self {
        Self {
            failed_conditions: targets
                .into_iter()
                .zip(reasons)
                .filter(|(_, reason)| reason.code() == Some("ConditionalCheckFailed"))
                .map(|(target, reason)| (target.id, reason.item))
                .collect(),
        }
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

/// DynamoDB refuses an empty map of expression names or values.
fn non_empty<V>(map: HashMap<String, V>) -> Option<HashMap<String, V>> {
    (!map.is_empty()).then_some(map)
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
            TtlConfig,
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
        cancelled_with_items(
            codes
                .iter()
                .map(|code| CancellationReason::builder().code(*code).build())
                .collect(),
        )
    }

    fn cancelled_with_items(
        reasons: Vec<CancellationReason>,
    ) -> SdkError<TransactWriteItemsError, HttpResponse> {
        SdkError::service_error(
            TransactWriteItemsError::TransactionCanceledException(
                TransactionCanceledException::builder()
                    .set_cancellation_reasons(Some(reasons))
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
                let [create, create_if_absent, update, check, delete] = items.as_slice() else {
                    return false;
                };
                let create = create.put().unwrap();
                let create_if_absent = create_if_absent.put().unwrap();
                let update = update.update().unwrap();
                let check = check.condition_check().unwrap();
                let delete = delete.delete().unwrap();
                let all_old = Some(&ReturnValuesOnConditionCheckFailure::AllOld);
                create.table_name() == "my_table"
                    && create.condition_expression().is_none()
                    && create.item().get("sk") == Some(&AttributeValue::S("@GRANT[a]".into()))
                    && create.item().contains_key("created_at")
                    && create_if_absent.condition_expression() == Some("attribute_not_exists(pk)")
                    && create_if_absent.item().get("sk")
                        == Some(&AttributeValue::S("@GRANT[c]".into()))
                    && create_if_absent.return_values_on_condition_check_failure() == all_old
                    && update.condition_expression().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains(":unchanged_updated_at_string")
                    })
                    && update.return_values_on_condition_check_failure() == all_old
                    && check.key().get("sk") == Some(&AttributeValue::S("@GRANT[d]".into()))
                    && check
                        .condition_expression()
                        .contains("attribute_exists(pk)")
                    && check.expression_attribute_names().is_some()
                    && check.return_values_on_condition_check_failure() == all_old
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
            .create_item_if_absent::<Grant>(PkSk::root(), GrantData { key: "c".into() })
            .unwrap();
        let before = claim("alice");
        let mut after = before.clone();
        after.data.owner = Some("bob".into());
        transaction
            .update_item_with_conditions(&after, vec![UpdateCondition::unchanged_since(&before)])
            .unwrap();
        transaction
            .check_item::<Grant>(
                &PkSk {
                    pk: "ROOT".into(),
                    sk: "@GRANT[d]".into(),
                },
                vec![UpdateCondition::FieldIsSome("key".into())],
            )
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
        assert_eq!(recorded.len(), 4);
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

            assert!(matches!(
                util.transact_write(transaction).await.unwrap(),
                DynamoTransactionOutcome::Cancelled(_)
            ));
            assert!(overlay.snapshot("my_table").is_empty());
        }
    }

    #[tokio::test]
    async fn test_cancellation_tells_the_item_a_condition_failed_on() {
        let alice = claim("alice");
        let mut backend = MockDynamoBackend::new();
        backend.expect_transact_write_items().returning(|_| {
            let mut item = key_of(&PkSk {
                pk: "ROOT".into(),
                sk: "@CLAIM".into(),
            });
            item.insert("owner".to_string(), AttributeValue::S("carol".into()));
            Err(cancelled_with_items(vec![
                CancellationReason::builder().code("None").build(),
                CancellationReason::builder()
                    .code("ConditionalCheckFailed")
                    .set_item(Some(item))
                    .build(),
                CancellationReason::builder()
                    .code("ConditionalCheckFailed")
                    .build(),
            ]))
        });
        let (util, _) = build_util(backend).await;
        let mut transaction = util.transaction();
        let grant = transaction
            .create_item::<Grant>(PkSk::root(), GrantData { key: "a".into() })
            .unwrap();
        transaction
            .check_item::<Claim>(alice.id(), vec![UpdateCondition::unchanged_since(&alice)])
            .unwrap();
        let missing = PkSk {
            pk: "ROOT".into(),
            sk: "@GRANT[gone]".into(),
        };
        transaction
            .check_item::<Grant>(&missing, Vec::new())
            .unwrap();

        let DynamoTransactionOutcome::Cancelled(cancellation) =
            util.transact_write(transaction).await.unwrap()
        else {
            panic!("expected a cancellation");
        };
        let FailedCondition::Existing(current) =
            cancellation.failed_condition::<Claim>(alice.id()).unwrap()
        else {
            panic!("expected the claim its condition failed on");
        };
        assert_eq!(current.data.owner.as_deref(), Some("carol"));
        assert!(matches!(
            cancellation.failed_condition::<Grant>(&missing).unwrap(),
            FailedCondition::Missing
        ));
        assert!(matches!(
            cancellation.failed_condition::<Grant>(&grant.id).unwrap(),
            FailedCondition::NotFailed
        ));
    }

    #[tokio::test]
    async fn test_conditional_delete_and_create_with_options_send_their_conditions() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_transact_write_items()
            .times(1)
            .withf(|items| {
                let [delete, create] = items.as_slice() else {
                    return false;
                };
                let delete = delete.delete().unwrap();
                let create = create.put().unwrap();
                let all_old = Some(&ReturnValuesOnConditionCheckFailure::AllOld);
                delete.key().get("sk") == Some(&AttributeValue::S("@GRANT[b]".into()))
                    && delete.condition_expression().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)") && condition.contains(" = ")
                    })
                    && delete
                        .expression_attribute_values()
                        .unwrap()
                        .values()
                        .any(|value| value == &AttributeValue::S("b".into()))
                    && delete.return_values_on_condition_check_failure() == all_old
                    && create.condition_expression() == Some("attribute_not_exists(pk)")
                    && create.item().get("ttl") == Some(&AttributeValue::N("1900000000".into()))
            })
            .returning(|_| Ok(TransactWriteItemsOutput::builder().build()));
        let (util, overlay) = build_util(backend).await;

        let mut transaction = util.transaction();
        transaction
            .delete_item_with_conditions::<Grant>(
                PkSk {
                    pk: "ROOT".into(),
                    sk: "@GRANT[b]".into(),
                },
                vec![UpdateCondition::PartialEq(GrantData { key: "b".into() })],
            )
            .unwrap();
        transaction
            .create_item_if_absent_opt::<Grant>(
                PkSk::root(),
                GrantData { key: "c".into() },
                CreateOptions::default().ttl(TtlConfig::CustomDate(
                    chrono::DateTime::from_timestamp(1_900_000_000, 0).unwrap(),
                )),
            )
            .unwrap();

        assert_eq!(
            util.transact_write(transaction).await.unwrap(),
            DynamoTransactionOutcome::Committed
        );
        assert_eq!(overlay.snapshot("my_table").len(), 2);
    }

    #[tokio::test]
    async fn test_transaction_without_update_readback_reads_nothing_after_the_commit() {
        // The mock has no expectation for a read, so one would panic.
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_transact_write_items()
            .times(1)
            .returning(|_| Ok(TransactWriteItemsOutput::builder().build()));
        let (util, overlay) = build_util(backend).await;
        let mut transaction = util.transaction().without_update_readback();
        let before = claim("alice");
        transaction
            .update_item_with_conditions(&before, vec![UpdateCondition::unchanged_since(&before)])
            .unwrap();
        transaction
            .create_item::<Grant>(PkSk::root(), GrantData { key: "a".into() })
            .unwrap();

        assert_eq!(
            util.transact_write(transaction).await.unwrap(),
            DynamoTransactionOutcome::Committed
        );
        assert!(matches!(
            overlay.snapshot("my_table").as_slice(),
            [OverlayMutation::Put { id, .. }] if id.sk == "@GRANT[a]"
        ));
    }

    #[tokio::test]
    async fn test_transaction_refuses_a_second_write_to_one_item() {
        let (util, _) = build_util(MockDynamoBackend::new()).await;
        let mut transaction = util.transaction();
        let alice = claim("alice");
        transaction
            .update_item_with_conditions(&alice, Vec::new())
            .unwrap();
        assert!(transaction
            .check_item::<Claim>(alice.id(), Vec::new())
            .is_err());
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

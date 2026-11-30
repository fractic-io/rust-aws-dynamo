#[cfg(test)]
mod tests {
    use crate::context::test_ctx::TestCtx;
    use crate::errors::DynamoNotFound;
    use crate::schema::{IdLogic, Timestamp};
    use crate::util::{
        CreateOptions, DynamoInsertPosition, GetOptions, QueryAllOptions, TtlConfig,
        UpdateCondition, AUTO_FIELDS_TTL, COLLAPSE_DATA_RESERVED_KEY,
        COLLAPSE_PLACEHOLDER_RESERVED_KEY, EXPAND_DATA_RESERVED_KEY,
    };
    use crate::{
        dynamo_object,
        schema::{AutoFields, DynamoObject, NestingLogic, PkSk},
        util::{
            backend::MockDynamoBackend,
            consistency_overlay::{InMemoryDynamoConsistencyOverlay, OverlayMutation},
            DynamoGenericQuery, DynamoQuery, DynamoUtil, AUTO_FIELDS_CREATED_AT, AUTO_FIELDS_SORT,
            AUTO_FIELDS_UPDATED_AT,
        },
    };

    use aws_sdk_dynamodb::{
        operation::{
            batch_get_item::BatchGetItemOutput, batch_write_item::BatchWriteItemOutput,
            delete_item::DeleteItemOutput, get_item::GetItemOutput, put_item::PutItemOutput,
            query::QueryOutput, scan::ScanOutput, update_item::UpdateItemOutput,
        },
        types::{AttributeValue, DeleteRequest, KeysAndAttributes, PutRequest, WriteRequest},
    };
    use chrono::{DateTime, Utc};
    use fractic_core::collection;
    use mockall::predicate::*;
    use serde::{Deserialize, Serialize};
    use std::borrow::Cow;
    use std::collections::{HashMap, HashSet};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct TestDynamoObjectData {
        val_non_null: String,
        val_nullable: Option<String>,
    }
    dynamo_object!(
        TestDynamoObject,
        TestDynamoObjectData,
        "TEST",
        IdLogic::UuidV4,
        NestingLogic::InlineChildOfAny
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct TestUuidV7DynamoObjectData {
        val_non_null: String,
        val_nullable: Option<String>,
    }
    dynamo_object!(
        TestUuidV7DynamoObject,
        TestUuidV7DynamoObjectData,
        "TIMETEST",
        IdLogic::UuidV7,
        NestingLogic::InlineChildOfAny
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct RenamedUpdateObjectData {
        name: Option<String>,
    }
    dynamo_object!(
        RenamedUpdateObject,
        RenamedUpdateObjectData,
        "RENAMEDUPDATE",
        IdLogic::UuidV4,
        NestingLogic::InlineChildOfAny,
        renamed = ["old_name" -> "name"]
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct RenamedNestedUpdateObjectData {
        profile: Option<RenamedNestedProfile>,
    }
    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct RenamedNestedProfile {
        name: Option<String>,
    }
    dynamo_object!(
        RenamedNestedUpdateObject,
        RenamedNestedUpdateObjectData,
        "RENAMEDNESTEDUPDATE",
        IdLogic::UuidV4,
        NestingLogic::InlineChildOfAny,
        renamed = ["old_profile" -> "profile"]
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct MaterializedUpdateObjectData {
        email: String,
        active: bool,
        note: Option<String>,
    }
    dynamo_object!(
        MaterializedUpdateObject,
        MaterializedUpdateObjectData,
        "MATERIALIZEDUPDATE",
        IdLogic::UuidV4,
        NestingLogic::InlineChildOfAny,
        renamed = ["old_email_normalized" => "email_normalized"],
        materialized = |id, data| {
            "email_normalized" => data.email.trim().to_lowercase(),
            "active_lookup" => data.active.then(|| format!("{}|{}", id.pk, id.sk)),
        },
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct BatchOptTopLevelDynamoObjectData {
        val: String,
    }
    dynamo_object!(
        BatchOptTopLevelDynamoObject,
        BatchOptTopLevelDynamoObjectData,
        "BATCHOPTTOPLEVEL",
        IdLogic::BatchOptimized { batch_size: 2 },
        NestingLogic::TopLevelChildOfAny
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct BatchOptInlineDynamoObjectData {
        val: String,
    }
    dynamo_object!(
        BatchOptInlineDynamoObject,
        BatchOptInlineDynamoObjectData,
        "BATCHOPTINLINE",
        IdLogic::BatchOptimized { batch_size: 3 },
        NestingLogic::InlineChildOfAny
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct PartitionedSingletonData {
        val: String,
        num: u32,
    }
    dynamo_object!(
        PartitionedSingleton,
        PartitionedSingletonData,
        "PARTSINGLE",
        IdLogic::SingletonExt,
        NestingLogic::Root
    );

    #[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
    pub struct PartitionedIndexedSingletonData {
        key: String,
        payload: String,
    }
    dynamo_object!(
        PartitionedIndexedSingleton,
        PartitionedIndexedSingletonData,
        "PARTINDEX",
        IdLogic::IndexedSingletonExt(Box::new(|data: &PartitionedIndexedSingletonData| {
            Cow::Borrowed(&data.key)
        })),
        NestingLogic::Root
    );

    async fn build_util(mock_backend: MockDynamoBackend) -> DynamoUtil {
        let ctx = TestCtx::init_test("mock-region".to_string());
        ctx.override_dynamo_backend(Arc::new(mock_backend)).await;
        ctx.override_dynamo_consistency_overlay(Arc::new(
            InMemoryDynamoConsistencyOverlay::default(),
        ))
        .await;
        DynamoUtil::new(&*ctx, "my_table").await.unwrap()
    }

    fn build_item_no_data() -> (TestDynamoObject, HashMap<String, AttributeValue>) {
        (
            TestDynamoObject {
                id: PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123#TEST#1".to_string(),
                },
                auto_fields: AutoFields::default(),
                data: TestDynamoObjectData::default(),
            },
            collection! {
                "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                "sk".to_string() => AttributeValue::S("GROUP#123#TEST#1".to_string()),
                "val_non_null".to_string() => AttributeValue::S(String::new()),
                // "val_nullable" should not be present, since keys with null
                // values are skipped.
            },
        )
    }

    fn build_item_high_sort() -> (TestDynamoObject, HashMap<String, AttributeValue>) {
        (
            TestDynamoObject {
                id: PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123#TEST#2".to_string(),
                },
                auto_fields: AutoFields {
                    sort: Some(0.75),
                    ..Default::default()
                },
                data: TestDynamoObjectData {
                    val_non_null: "high_sort".to_string(),
                    val_nullable: None,
                },
            },
            collection! {
                "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                "sk".to_string() => AttributeValue::S("GROUP#123#TEST#2".to_string()),
                "sort".to_string() => AttributeValue::N("0.75".to_string()),
                "val_non_null".to_string() => AttributeValue::S("high_sort".to_string()),
                // "val_nullable" should not be present, since keys with null
                // values are skipped.
            },
        )
    }

    fn build_item_low_sort() -> (TestDynamoObject, HashMap<String, AttributeValue>) {
        (
            TestDynamoObject {
                id: PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123#TEST#3".to_string(),
                },
                auto_fields: AutoFields {
                    sort: Some(0.10001),
                    ..Default::default()
                },
                data: TestDynamoObjectData {
                    val_non_null: "low_sort".to_string(),
                    val_nullable: None,
                },
            },
            collection! {
                "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                "sk".to_string() => AttributeValue::S("GROUP#123#TEST#3".to_string()),
                "sort".to_string() => AttributeValue::N("0.10001".to_string()),
                "val_non_null".to_string() => AttributeValue::S("low_sort".to_string()),
                // "val_nullable" should not be present, since keys with null
                // values are skipped.
            },
        )
    }

    fn build_partitioned_placeholder(
        pk: &str,
        sk: &str,
        total: usize,
    ) -> HashMap<String, AttributeValue> {
        collection! {
            "pk".to_string() => AttributeValue::S(pk.to_string()),
            "sk".to_string() => AttributeValue::S(sk.to_string()),
            COLLAPSE_PLACEHOLDER_RESERVED_KEY.to_string() => AttributeValue::N(total.to_string()),
        }
    }

    fn build_partitioned_item(
        pk: &str,
        sk: &str,
        partition: &str,
    ) -> HashMap<String, AttributeValue> {
        collection! {
            "pk".to_string() => AttributeValue::S(pk.to_string()),
            "sk".to_string() => AttributeValue::S(sk.to_string()),
            COLLAPSE_DATA_RESERVED_KEY.to_string() => AttributeValue::S(partition.to_string()),
        }
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![
                    QueryOutput::builder()
                        .set_items(Some(vec![
                        build_item_high_sort().1,
                        build_item_no_data().1,
                        build_item_low_sort().1,
                        collection!(
                            "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                            "sk".to_string() => AttributeValue::S("GROUP#123#OTHEROBJECT#1".to_string())
                        )
                        ]))
                        .build(),
                ])
            });

        let util = build_util(backend).await;
        let result = util
            .query::<TestDynamoObject>(DynamoQuery::pk("ROOT").sk_begins_with("GROUP#123"))
            .await
            .unwrap();

        // Should have ignored object of label "OTHEROBJECT", since we are
        // are querying only TestDynamoObject, which has label "TEST".
        assert_eq!(result.len(), 3);

        // Lower sort value item first.
        assert_eq!(result[0].id(), build_item_low_sort().0.id());
        assert_eq!(result[0].data(), build_item_low_sort().0.data());
        assert_eq!(result[1].id(), build_item_high_sort().0.id());
        assert_eq!(result[1].data(), build_item_high_sort().0.data());
        assert_eq!(result[2].id(), build_item_no_data().0.id());
        assert_eq!(result[2].data(), build_item_no_data().0.data());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_with_pages() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![
                    QueryOutput::builder()
                        .set_items(Some(vec![
                            build_item_high_sort().1,
                            build_item_no_data().1,
                        ]))
                        .build(),
                    QueryOutput::builder()
                        .set_items(Some(vec![
                            build_item_low_sort().1,
                        ]))
                        .build(),
                    QueryOutput::builder()
                        .set_items(Some(vec![]))
                        .build(),
                    QueryOutput::builder()
                        .set_items(Some(vec![
                            collection!(
                                "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                                "sk".to_string() => AttributeValue::S("GROUP#123#OTHEROBJECT#1".to_string())
                            )
                        ]))
                        .build(),
                ])
            });

        let util = build_util(backend).await;
        let result = util
            .query::<TestDynamoObject>(DynamoQuery::pk("ROOT").sk_begins_with("GROUP#123"))
            .await
            .unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].id(), build_item_low_sort().0.id());
        assert_eq!(result[0].data(), build_item_low_sort().0.data());
        assert_eq!(result[1].id(), build_item_high_sort().0.id());
        assert_eq!(result[1].data(), build_item_high_sort().0.data());
        assert_eq!(result[2].id(), build_item_no_data().0.id());
        assert_eq!(result[2].data(), build_item_no_data().0.data());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_with_batch() {
        let sample_timestamp = Timestamp::now();

        let sample_batch_id_1 = PkSk {
            pk: "GROUP#456".to_string(),
            sk: "TEST#0001".to_string(),
        };
        let sample_batch_id_2 = PkSk {
            pk: "GROUP#456".to_string(),
            sk: "TEST#0002".to_string(),
        };
        let non_batch_id = build_item_no_data().0.id;

        let mut backend = MockDynamoBackend::new();
        let bid1 = sample_batch_id_1.clone();
        let bid2 = sample_batch_id_2.clone();
        let tm_str = serde_json::to_string(&sample_timestamp)
            .unwrap()
            .strip_prefix("\"")
            .unwrap()
            .strip_suffix("\"")
            .unwrap()
            .to_string();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("GROUP#456".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("TEST#".to_string()),
                }),
                eq(None),
                eq(false),
            )
            .returning(move |_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        // Non-batch item:
                        build_item_no_data().1,
                        // Batch item without sort:
                        collection! {
                            "pk".to_string() => AttributeValue::S(bid1.pk.clone()),
                            "sk".to_string() => AttributeValue::S(bid1.sk.clone()),
                            EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                                AttributeValue::M(build_item_high_sort().1),
                                AttributeValue::M(build_item_low_sort().1),
                            ]),
                        },
                        // Mismatching type (should be ignored):
                        collection! {
                            "pk".to_string() => AttributeValue::S("GROUP#456".to_string()),
                            "sk".to_string() => AttributeValue::S("OTHER#5555".to_string()),
                        },
                        // Batch item with sort:
                        collection! {
                            "pk".to_string() => AttributeValue::S(bid2.pk.clone()),
                            "sk".to_string() => AttributeValue::S(bid2.sk.clone()),
                            AUTO_FIELDS_CREATED_AT.to_string() => AttributeValue::S(tm_str.clone()),
                            AUTO_FIELDS_UPDATED_AT.to_string() => AttributeValue::S(tm_str.clone()),
                            EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                                AttributeValue::M(build_item_high_sort().1),
                                AttributeValue::M(build_item_low_sort().1),
                            ]),
                            AUTO_FIELDS_SORT.to_string() => AttributeValue::N("0.5".to_string()),
                        },
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;
        let result = util
            .query::<TestDynamoObject>(DynamoQuery::pk("GROUP#456").sk_begins_with("TEST#"))
            .await
            .unwrap();

        // Should have expanded the batch into individual items.
        assert_eq!(result.len(), 5);
        let (item_1, item_2, item_3, item_4, item_5) = {
            let mut iter = result.into_iter();
            (
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            )
        };

        // Within a batch, should be sorted by batch order (inner sort value
        // should be dropped). At the top-level, however, sorting should still
        // work as normal.
        assert_eq!(item_1.data.val_non_null, "high_sort");
        assert_eq!(item_1.auto_fields.sort, Some(0.5)); // Should buble up to top.
        assert_eq!(item_2.data.val_non_null, "low_sort");
        assert_eq!(item_2.auto_fields.sort, Some(0.5)); // Also, but not above item 1.
        assert_eq!(item_3.data.val_non_null, "");
        assert_eq!(item_3.auto_fields.sort, None);
        assert_eq!(item_4.data.val_non_null, "high_sort");
        assert_eq!(item_4.auto_fields.sort, None);
        assert_eq!(item_5.data.val_non_null, "low_sort");
        assert_eq!(item_5.auto_fields.sort, None);

        // Batch items should have (share) the batch's ID:
        assert_eq!(*item_1.id(), sample_batch_id_2);
        assert_eq!(*item_2.id(), sample_batch_id_2);
        assert_eq!(*item_3.id(), non_batch_id);
        assert_eq!(*item_4.id(), sample_batch_id_1);
        assert_eq!(*item_5.id(), sample_batch_id_1);

        // And the batch's metadata:
        assert_eq!(
            item_1.auto_fields.created_at,
            Some(sample_timestamp.clone())
        );
        assert_eq!(
            item_1.auto_fields.updated_at,
            Some(sample_timestamp.clone())
        );
        assert_eq!(
            item_2.auto_fields.created_at,
            Some(sample_timestamp.clone())
        );
        assert_eq!(
            item_2.auto_fields.updated_at,
            Some(sample_timestamp.clone())
        );
        assert_eq!(item_3.auto_fields.created_at, None);
        assert_eq!(item_3.auto_fields.updated_at, None);
        assert_eq!(item_4.auto_fields.created_at, None);
        assert_eq!(item_4.auto_fields.updated_at, None);
        assert_eq!(item_5.auto_fields.created_at, None);
        assert_eq!(item_5.auto_fields.updated_at, None);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_generic() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123#TEST".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_item_high_sort().1,
                        build_item_low_sort().1,
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;

        let result = util
            .query_generic(DynamoGenericQuery::pk("ROOT").sk_begins_with("GROUP#123#TEST"))
            .await
            .unwrap();

        assert_eq!(result.len(), 2);

        // Lower sort value item first.
        assert_eq!(result[0], build_item_low_sort().1);
        assert_eq!(result[1], build_item_high_sort().1);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_generic_accepts_uuid_v7_range() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .withf(|table, index, condition, values, projection, consistent| {
                table == "my_table"
                    && index.is_none()
                    && condition == "pk = :pk_val AND sk BETWEEN :sk_val AND :sk_max"
                    && projection.is_none()
                    && !consistent
                    && matches!(values.get(":pk_val"), Some(AttributeValue::S(pk)) if pk == "ROOT")
                    && matches!(values.get(":sk_val"), Some(AttributeValue::S(sk)) if sk.starts_with("PARENT#1#TIMETEST#"))
                    && matches!(values.get(":sk_max"), Some(AttributeValue::S(sk)) if sk.starts_with("PARENT#1#TIMETEST#"))
            })
            .returning(|_, _, _, _, _, _| Ok(vec![QueryOutput::builder().build()]));

        let util = build_util(backend).await;
        let query = DynamoGenericQuery::pk("ROOT")
            .sk_uuidv7_range::<TestUuidV7DynamoObject>("PARENT#1#TIMETEST#", 1_000, 2_000)
            .unwrap();
        let result = util.query_generic(query).await.unwrap();

        assert!(result.is_empty());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_collapses_partitioned_items() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("@PARTSINGLE".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_partitioned_placeholder("ROOT", "@PARTSINGLE", 2),
                        build_partitioned_item("ROOT", "@PARTSINGLE+0", "{\"val\":\"hel"),
                        build_partitioned_item("ROOT", "@PARTSINGLE+1", "lo\",\"num\":7}"),
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;
        let result = util
            .query::<PartitionedSingleton>(DynamoQuery::pk("ROOT").sk_begins_with("@PARTSINGLE"))
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].id.pk, "ROOT");
        assert_eq!(result[0].id.sk, "@PARTSINGLE");
        assert_eq!(result[0].data.val, "hello");
        assert_eq!(result[0].data.num, 7);
        assert_eq!(result[0].auto_fields, AutoFields::default());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_get_item() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("GROUP#123#TEST#2".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(build_item_high_sort().1))
                    .build())
            });

        let util = build_util(backend).await;

        let result = util
            .get_item::<TestDynamoObject>(PkSk {
                pk: "ROOT".to_string(),
                sk: "GROUP#123#TEST#2".to_string(),
            })
            .await
            .unwrap();

        assert!(result.is_some());
        let item = result.unwrap();
        assert_eq!(item.pk(), "ROOT");
        assert_eq!(item.sk(), "GROUP#123#TEST#2");
        assert_eq!(item.data.val_non_null, "high_sort".to_string());
        assert_eq!(item.data.val_nullable, None);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_get_item_opt_consistent() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("GROUP#123#TEST#2".to_string())
                }),
                eq(None),
                eq(true),
            )
            .once()
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(build_item_high_sort().1))
                    .build())
            });

        let result = build_util(backend)
            .await
            .get_item_opt::<TestDynamoObject>(
                PkSk {
                    pk: "ROOT".into(),
                    sk: "GROUP#123#TEST#2".into(),
                },
                GetOptions::consistent(),
            )
            .await
            .unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_get_item_partitioned_singleton_uses_query_and_collapses() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("@PARTSINGLE".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_partitioned_placeholder("ROOT", "@PARTSINGLE", 2),
                        build_partitioned_item("ROOT", "@PARTSINGLE+0", "{\"val\":\"hel"),
                        build_partitioned_item("ROOT", "@PARTSINGLE+1", "lo\",\"num\":7}"),
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;
        let result = util
            .get_item::<PartitionedSingleton>(PkSk {
                pk: "ROOT".to_string(),
                sk: "@PARTSINGLE".to_string(),
            })
            .await
            .unwrap();

        let item = result.unwrap();
        assert_eq!(item.id.pk, "ROOT");
        assert_eq!(item.id.sk, "@PARTSINGLE");
        assert_eq!(item.data.val, "hello");
        assert_eq!(item.data.num, 7);
        assert_eq!(item.auto_fields, AutoFields::default());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_get_item_opt_partitioned_consistent_uses_consistent_query() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("@PARTSINGLE".to_string())
                }),
                eq(None),
                eq(true),
            )
            .once()
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_partitioned_placeholder("ROOT", "@PARTSINGLE", 2),
                        build_partitioned_item("ROOT", "@PARTSINGLE+0", "{\"val\":\"hel"),
                        build_partitioned_item("ROOT", "@PARTSINGLE+1", "lo\",\"num\":7}"),
                    ]))
                    .build()])
            });

        let result = build_util(backend)
            .await
            .get_item_opt::<PartitionedSingleton>(
                PkSk {
                    pk: "ROOT".into(),
                    sk: "@PARTSINGLE".into(),
                },
                GetOptions::default().consistent_read(true),
            )
            .await
            .unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_item_exists() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("GROUP#123#TEST#2".to_string())
                }),
                eq(Some("pk".to_string())),
                eq(false),
            )
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    }))
                    .build())
            });
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("NOT_EXISTS#456".to_string())
                }),
                eq(Some("pk".to_string())),
                eq(false),
            )
            .returning(|_, _, _, _| Ok(GetItemOutput::builder().set_item(None).build()));

        let util = build_util(backend).await;

        let expect_exists = util
            .item_exists(PkSk {
                pk: "ROOT".to_string(),
                sk: "GROUP#123#TEST#2".to_string(),
            })
            .await;
        let expect_not_exists = util
            .item_exists(PkSk {
                pk: "ROOT".to_string(),
                sk: "NOT_EXISTS#456".to_string(),
            })
            .await;

        assert!(expect_exists.is_ok());
        assert!(expect_not_exists.is_ok());
        assert!(expect_exists.unwrap());
        assert!(!expect_not_exists.unwrap());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_item_exists_opt_consistent() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("TEST#1".to_string())
                }),
                eq(Some("pk".to_string())),
                eq(true),
            )
            .once()
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string())
                    }))
                    .build())
            });

        let exists = build_util(backend)
            .await
            .item_exists_opt(
                PkSk {
                    pk: "ROOT".into(),
                    sk: "TEST#1".into(),
                },
                GetOptions::consistent(),
            )
            .await
            .unwrap();
        assert!(exists);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_create_item() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_put_item()
            .withf(|_, item| {
                item.get(AUTO_FIELDS_CREATED_AT).is_some()
                    && item.get(AUTO_FIELDS_UPDATED_AT).is_some()
                    && item.get(AUTO_FIELDS_SORT).is_some()
                    && item.get(AUTO_FIELDS_SORT).unwrap().as_n().unwrap() == "0.75"
                    && item.get(AUTO_FIELDS_TTL).is_none()
                    && item.get("val_non_null").is_some()
                    && item.get("val_nullable").is_none()
            })
            .returning(|_, _| Ok(PutItemOutput::builder().build()));

        let util = build_util(backend).await;

        let new_item = build_item_high_sort().0;

        let result = util
            .create_item_opt::<TestDynamoObject>(
                &PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123".to_string(),
                },
                new_item.data,
                CreateOptions::default().custom_sort(0.75),
            )
            .await
            .unwrap();

        assert_eq!(result.pk(), "ROOT".to_string());
        assert!(result.sk().starts_with("GROUP#123#TEST#"));
        assert_eq!(result.sk().len(), "GROUP#123#TEST#".len() + 22);
        assert!(matches!(
            util.consistency_overlay.snapshot("my_table").as_slice(),
            [OverlayMutation::Put { id, .. }] if id == result.id()
        ));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_create_item_persists_materialized_attributes() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_put_item()
            .withf(|_, item| {
                item.get("email_normalized").is_some_and(|value| {
                    value.as_s().is_ok_and(|value| value == "user@example.com")
                }) && item.get("active_lookup").is_some_and(|value| {
                    value
                        .as_s()
                        .is_ok_and(|value| value.starts_with("ROOT|GROUP#123#MATERIALIZEDUPDATE#"))
                })
            })
            .returning(|_, _| Ok(PutItemOutput::builder().build()));
        let util = build_util(backend).await;

        util.create_item::<MaterializedUpdateObject>(
            &PkSk {
                pk: "ROOT".to_string(),
                sk: "GROUP#123".to_string(),
            },
            MaterializedUpdateObjectData {
                email: " User@Example.COM ".to_string(),
                active: true,
                note: None,
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_create_item_ordered_opt_uses_creation_token() {
        let mut backend = MockDynamoBackend::new();
        backend.expect_query().returning(|_, _, _, _, _, _| {
            Ok(vec![QueryOutput::builder().set_items(Some(vec![])).build()])
        });
        backend
            .expect_put_item()
            .withf(|_, item| {
                item.get(AUTO_FIELDS_SORT)
                    .is_some_and(|sort| sort.as_n().is_ok_and(|sort| sort == "2.0"))
            })
            .returning(|_, _| Ok(PutItemOutput::builder().build()));
        let util = build_util(backend).await;
        let parent_id = PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#123".to_string(),
        };
        let data = TestDynamoObjectData::default();
        let token = util
            .create_token::<TestDynamoObject>(&parent_id, &data)
            .unwrap();
        let expected_id = token.id().clone();

        let result = util
            .create_item_ordered_opt::<TestDynamoObject>(
                &parent_id,
                data,
                DynamoInsertPosition::Last,
                CreateOptions::default().token(token),
            )
            .await
            .unwrap();

        assert_eq!(result.id, expected_id);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_create_item_with_ttl() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_put_item()
            .withf(|_, item| {
                item.get(AUTO_FIELDS_CREATED_AT).is_some()
                    && item.get(AUTO_FIELDS_UPDATED_AT).is_some()
                    && item.get(AUTO_FIELDS_SORT).is_none()
                    && item.get(AUTO_FIELDS_TTL).is_some()
                    && DateTime::from_timestamp(
                        item.get(AUTO_FIELDS_TTL)
                            .unwrap()
                            .as_n()
                            .unwrap()
                            .parse()
                            .unwrap(),
                        0,
                    )
                    .unwrap()
                    .format("%Y-%m-%d")
                    .to_string()
                        == (Utc::now() + chrono::Duration::days(365))
                            .format("%Y-%m-%d")
                            .to_string()
                    && item.get("val_non_null").is_some()
                    && item.get("val_nullable").is_none()
            })
            .returning(|_, _| Ok(PutItemOutput::builder().build()));

        let util = build_util(backend).await;

        let new_item = build_item_high_sort().0;

        let result = util
            .create_item_opt::<TestDynamoObject>(
                &PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123".to_string(),
                },
                new_item.data,
                CreateOptions::default().ttl(TtlConfig::OneYear),
            )
            .await
            .unwrap();

        assert_eq!(result.pk(), "ROOT".to_string());
        assert!(result.sk().starts_with("GROUP#123#TEST#"));
        assert_eq!(result.sk().len(), "GROUP#123#TEST#".len() + 22);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_create_item_partitioned_singleton_overwrites_stale_partitions() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("@PARTSINGLE".to_string()),
                }),
                eq(None),
                eq(true),
            )
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        COLLAPSE_PLACEHOLDER_RESERVED_KEY.to_string() => AttributeValue::N("3".to_string()),
                    }))
                    .build())
            });
        backend
            .expect_batch_delete_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("@PARTSINGLE+2".to_string()),
                }]),
            )
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));
        backend
            .expect_batch_put_item()
            .withf(|table, items| {
                table == "my_table"
                    && items.len() == 3
                    && items.iter().any(|i| {
                        i.get("sk").unwrap().as_s().unwrap() == "@PARTSINGLE"
                            && i.get(AUTO_FIELDS_CREATED_AT).is_some()
                            && i.get(AUTO_FIELDS_UPDATED_AT).is_some()
                            && i.get(AUTO_FIELDS_SORT).is_none()
                    })
                    && items
                        .iter()
                        .filter(|i| {
                            matches!(
                                i.get("sk").and_then(|v| v.as_s().ok()),
                                Some(sk) if (sk == "@PARTSINGLE+0") || (sk == "@PARTSINGLE+1")
                            ) && i.get(AUTO_FIELDS_CREATED_AT).is_none()
                                && i.get(AUTO_FIELDS_UPDATED_AT).is_none()
                                && i.get(AUTO_FIELDS_SORT).is_none()
                        })
                        .count()
                        == 2
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        let result = util
            .create_item::<PartitionedSingleton>(
                PkSk::root(),
                PartitionedSingletonData {
                    val: "x".repeat(350_000),
                    num: 7,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            result.id,
            PkSk {
                pk: "ROOT".to_string(),
                sk: "@PARTSINGLE".to_string(),
            }
        );
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_create_item() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_put_item()
            .withf(|_, items| {
                items.len() == 2
                    && items.iter().all(|item| {
                        item.get(AUTO_FIELDS_CREATED_AT).is_some()
                            && item.get(AUTO_FIELDS_UPDATED_AT).is_some()
                            && item.get(AUTO_FIELDS_SORT).is_some()
                            && item.get(AUTO_FIELDS_TTL).is_none()
                            && item.get("val_non_null").is_some()
                            && item.get("val_nullable").is_none()
                    })
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let item1 = build_item_no_data().0;
        let item2 = build_item_no_data().0;
        let items = vec![
            (item1.data, CreateOptions::default().custom_sort(0.12)),
            (item2.data, CreateOptions::default().custom_sort(12.0)),
        ];

        let result = util
            .batch_create_item_opt::<TestDynamoObject>(
                &PkSk {
                    pk: "ROOT".to_string(),
                    sk: "GROUP#123".to_string(),
                },
                items,
            )
            .await
            .unwrap();

        assert_eq!(result.len(), 2);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_create_item_uuid_v7_ids_are_unique() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_put_item()
            .withf(|_, items| {
                if items.len() != 3 {
                    return false;
                }
                let values = items
                    .iter()
                    .map(|item| {
                        let sk = item.get("sk")?.as_s().ok()?;
                        let value = sk.rsplit('#').next()?;
                        Some((sk.clone(), value.to_string()))
                    })
                    .collect::<Option<Vec<_>>>();
                let Some(values) = values else {
                    return false;
                };
                values.iter().all(|(sk, value)| {
                    sk.starts_with("GROUP#123#TIMETEST#")
                        && value.len() == 22
                        && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
                }) && values.windows(2).all(|pair| pair[0].1 < pair[1].1)
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        let parent_id = PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#123".to_string(),
        };
        let result = util
            .batch_create_item::<TestUuidV7DynamoObject>(
                &parent_id,
                vec![
                    TestUuidV7DynamoObjectData::default(),
                    TestUuidV7DynamoObjectData::default(),
                    TestUuidV7DynamoObjectData::default(),
                ],
            )
            .await
            .unwrap();

        assert_eq!(result.len(), 3);
        let values = result
            .iter()
            .map(|item| item.sk().rsplit('#').next().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(values.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_create_item_partitioned_indexed_singleton_flattens_writes() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_get_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[a]".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[b]".to_string()),
                    },
                ]),
                eq(None),
                eq(true),
            )
            .returning(|_, _, _, _| {
                Ok(BatchGetItemOutput::builder()
                    .set_responses(Some(collection! {
                        "my_table".to_string() => vec![],
                    }))
                    .build())
            });
        backend
            .expect_batch_put_item()
            .withf(|table, items| {
                table == "my_table"
                    && items.len() == 4
                    && items
                        .iter()
                        .any(|i| i.get("sk").unwrap().as_s().unwrap() == "@PARTINDEX[a]")
                    && items
                        .iter()
                        .any(|i| i.get("sk").unwrap().as_s().unwrap() == "@PARTINDEX[a]+0")
                    && items
                        .iter()
                        .any(|i| i.get("sk").unwrap().as_s().unwrap() == "@PARTINDEX[b]")
                    && items
                        .iter()
                        .any(|i| i.get("sk").unwrap().as_s().unwrap() == "@PARTINDEX[b]+0")
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        let result = util
            .batch_create_item::<PartitionedIndexedSingleton>(
                PkSk::root(),
                vec![
                    PartitionedIndexedSingletonData {
                        key: "a".to_string(),
                        payload: "one".to_string(),
                    },
                    PartitionedIndexedSingletonData {
                        key: "b".to_string(),
                        payload: "two".to_string(),
                    },
                ],
            )
            .await
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].id.sk, "@PARTINDEX[a]");
        assert_eq!(result[1].id.sk, "@PARTINDEX[b]");
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_with_null() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2 REMOVE #rmk1"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && values.get(":v3").is_none()
                    && {
                        let mut v = vec![keys.get("#k1").unwrap(), keys.get("#k2").unwrap()];
                        v.sort();
                        v
                    } == vec![&"updated_at".to_string(), &"val_non_null".to_string()]
                    && keys.get("#rmk1").unwrap() == "val_nullable"
                    && matches!(condition, Some(c) if c == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: TestDynamoObjectData {
                val_non_null: "new_data".into(),
                val_nullable: None,
            },
        };

        util.update_item(&update_item).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_records_returned_post_image() {
        let object = build_item_no_data().0;
        let post_image = build_item_no_data().1;
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .once()
            .returning(move |_, _, _, _, _, _| {
                Ok(UpdateItemOutput::builder()
                    .set_attributes(Some(post_image.clone()))
                    .build())
            });

        let util = build_util(backend).await;
        util.update_item(&object).await.unwrap();

        assert!(matches!(
            util.consistency_overlay.snapshot("my_table").as_slice(),
            [OverlayMutation::Put { id, .. }] if id == object.id()
        ));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_non_null() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2, #k3 = :v3"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && values.get(":v3").is_some()
                    && {
                        let mut v = vec![
                            keys.get("#k1").unwrap(),
                            keys.get("#k2").unwrap(),
                            keys.get("#k3").unwrap(),
                        ];
                        v.sort();
                        v
                    } == vec![
                        &"updated_at".to_string(),
                        &"val_non_null".to_string(),
                        &"val_nullable".to_string(),
                    ]
                    && keys.get("#rmk1").is_none()
                    && matches!(condition, Some(c) if c == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: TestDynamoObjectData {
                val_non_null: "new_data".into(),
                val_nullable: Some("non_null".into()),
            },
        };

        util.update_item(&update_item).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_sort_writes_sort_without_touching_data() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && {
                        let mut names = vec![
                            keys.get("#k1").unwrap().as_str(),
                            keys.get("#k2").unwrap().as_str(),
                        ];
                        names.sort();
                        names
                    } == vec![AUTO_FIELDS_SORT, AUTO_FIELDS_UPDATED_AT]
                    && matches!(condition, Some(c) if c == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.update_sort::<TestDynamoObject>(
            &PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            1.5,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_update_sort_rejects_non_finite_values() {
        let util = build_util(MockDynamoBackend::new()).await;
        let id = PkSk {
            pk: "ABC#123".to_string(),
            sk: "TEST#321".to_string(),
        };
        assert!(util
            .update_sort::<TestDynamoObject>(&id, f64::NAN)
            .await
            .is_err());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_sets_and_removes_materialized_attributes() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, _, _, values, names, condition| {
                let set_names = names
                    .iter()
                    .filter_map(|(placeholder, name)| placeholder.starts_with("#k").then_some(name))
                    .collect::<HashSet<_>>();
                let remove_names = names
                    .iter()
                    .filter_map(|(placeholder, name)| {
                        placeholder.starts_with("#rmk").then_some(name)
                    })
                    .collect::<HashSet<_>>();
                set_names.contains(&"email_normalized".to_string())
                    && set_names.contains(&"email".to_string())
                    && set_names.contains(&"active".to_string())
                    && set_names.contains(&"updated_at".to_string())
                    && remove_names.contains(&"active_lookup".to_string())
                    && remove_names.contains(&"old_email_normalized".to_string())
                    && remove_names.contains(&"note".to_string())
                    && values
                        .values()
                        .any(|value| value.as_s().is_ok_and(|value| value == "user@example.com"))
                    && matches!(condition, Some(value) if value == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));
        let util = build_util(backend).await;
        let object = MaterializedUpdateObject::new(
            PkSk {
                pk: "ROOT".to_string(),
                sk: "MATERIALIZEDUPDATE#1".to_string(),
            },
            MaterializedUpdateObjectData {
                email: "User@Example.COM".to_string(),
                active: false,
                note: None,
            },
        );

        util.update_item(&object).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_refresh_materialized_attributes_only_and_checks_source_data() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, _, _, values, names, condition| {
                let set_names = names
                    .iter()
                    .filter_map(|(placeholder, name)| placeholder.starts_with("#k").then_some(name))
                    .collect::<HashSet<_>>();
                let remove_names = names
                    .iter()
                    .filter_map(|(placeholder, name)| {
                        placeholder.starts_with("#rmk").then_some(name)
                    })
                    .collect::<HashSet<_>>();
                set_names == HashSet::from([&"email_normalized".to_string()])
                    && remove_names.contains(&"active_lookup".to_string())
                    && remove_names.contains(&"old_email_normalized".to_string())
                    && !names.values().any(|name| name == "updated_at")
                    && values
                        .values()
                        .any(|value| value.as_s().is_ok_and(|value| value == "user@example.com"))
                    && names.values().any(|name| name == "email")
                    && names.values().any(|name| name == "active")
                    && names.values().any(|name| name == "note")
                    && condition.as_ref().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains("attribute_not_exists")
                    })
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));
        let util = build_util(backend).await;
        let object = MaterializedUpdateObject::new(
            PkSk {
                pk: "ROOT".to_string(),
                sk: "MATERIALIZEDUPDATE#1".to_string(),
            },
            MaterializedUpdateObjectData {
                email: "User@Example.COM".to_string(),
                active: false,
                note: None,
            },
        );

        util.refresh_materialized_attributes(&object).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_refresh_materialized_attributes_prefers_updated_at_condition() {
        let updated_at = Timestamp {
            seconds: 1_725_000_000,
            nanos: 123_456_789,
        };
        let expected_updated_at = updated_at.clone();
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(move |_, _, _, values, names, condition| {
                names
                    .get("#unchanged_updated_at")
                    .is_some_and(|name| name == AUTO_FIELDS_UPDATED_AT)
                    && !names
                        .values()
                        .any(|name| matches!(name.as_str(), "email" | "active" | "note"))
                    && values
                        .get(":unchanged_updated_at_string")
                        .is_some_and(|value| {
                            value.as_s().is_ok_and(|value| {
                                value
                                    == &format!(
                                        "{:011}.{:09}",
                                        expected_updated_at.seconds, expected_updated_at.nanos
                                    )
                            })
                        })
                    && values
                        .get(":unchanged_updated_at_map")
                        .is_some_and(|value| {
                            value.as_m().is_ok_and(|value| {
                                value.get("seconds").is_some_and(|seconds| {
                                    seconds.as_n().is_ok_and(|seconds| {
                                        seconds == &expected_updated_at.seconds.to_string()
                                    })
                                }) && value.get("nanos").is_some_and(|nanos| {
                                    nanos.as_n().is_ok_and(|nanos| {
                                        nanos == &expected_updated_at.nanos.to_string()
                                    })
                                })
                            })
                        })
                    && condition.as_ref().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains(":unchanged_updated_at_string")
                            && condition.contains(":unchanged_updated_at_map")
                    })
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));
        let util = build_util(backend).await;
        let object = MaterializedUpdateObject {
            id: PkSk {
                pk: "ROOT".to_string(),
                sk: "MATERIALIZEDUPDATE#1".to_string(),
            },
            data: MaterializedUpdateObjectData {
                email: "User@Example.COM".to_string(),
                active: false,
                note: None,
            },
            auto_fields: AutoFields {
                updated_at: Some(updated_at),
                ..Default::default()
            },
        };

        util.refresh_materialized_attributes(&object).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_unchanged_since_captures_updated_at_before_mutation() {
        let updated_at = Timestamp {
            seconds: 1_725_000_000,
            nanos: 123_456_789,
        };
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, _, _, values, names, condition| {
                names.get("#unchanged_updated_at") == Some(&AUTO_FIELDS_UPDATED_AT.to_string())
                    && !names
                        .keys()
                        .any(|placeholder| placeholder.starts_with("#c"))
                    && values
                        .values()
                        .any(|value| value.as_s().is_ok_and(|value| value == "new_data"))
                    && values
                        .get(":unchanged_updated_at_string")
                        .is_some_and(|value| {
                            value
                                .as_s()
                                .is_ok_and(|value| value == "01725000000.123456789")
                        })
                    && condition.as_ref().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains(":unchanged_updated_at_string")
                            && condition.contains(":unchanged_updated_at_map")
                    })
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));
        let util = build_util(backend).await;
        let mut object = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            data: TestDynamoObjectData {
                val_non_null: "old_data".to_string(),
                val_nullable: None,
            },
            auto_fields: AutoFields {
                updated_at: Some(updated_at),
                ..Default::default()
            },
        };

        let unchanged = UpdateCondition::unchanged_since(&object);
        object.data.val_non_null = "new_data".to_string();

        util.update_item_with_conditions(&object, vec![unchanged])
            .await
            .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_unchanged_since_captures_full_fallback_before_mutation() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, _, _, values, names, condition| {
                let old_value_matches = names.iter().any(|(placeholder, name)| {
                    if !placeholder.starts_with("#c") || name != "val_non_null" {
                        return false;
                    }
                    values
                        .get(&placeholder.replacen("#c", ":cv", 1))
                        .is_some_and(|value| value.as_s().is_ok_and(|value| value == "old_data"))
                });
                old_value_matches
                    && names.values().any(|name| name == "val_nullable")
                    && values
                        .values()
                        .any(|value| value.as_s().is_ok_and(|value| value == "new_data"))
                    && condition.as_ref().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains("attribute_not_exists")
                            && condition.contains(" = :cv")
                    })
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));
        let util = build_util(backend).await;
        let mut object = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            data: TestDynamoObjectData {
                val_non_null: "old_data".to_string(),
                val_nullable: None,
            },
            auto_fields: AutoFields::default(),
        };

        let unchanged = UpdateCondition::unchanged_since(&object);
        object.data.val_non_null = "new_data".to_string();
        object.data.val_nullable = Some("new_nullable".to_string());

        util.update_item_with_conditions(&object, vec![unchanged])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_multiple_unchanged_since_conditions_are_rejected() {
        let backend = MockDynamoBackend::new();
        let util = build_util(backend).await;
        let object = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            data: TestDynamoObjectData::default(),
            auto_fields: AutoFields::default(),
        };

        let result = util
            .update_item_with_conditions(
                &object,
                vec![
                    UpdateCondition::unchanged_since(&object),
                    UpdateCondition::unchanged_since(&object),
                ],
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_removes_renamed_field_when_setting_canonical_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, _, keys, condition| {
                let name_placeholder = keys
                    .iter()
                    .find_map(|(placeholder, key)| (key == "name").then_some(placeholder));
                let old_name_placeholder = keys
                    .iter()
                    .find_map(|(placeholder, key)| (key == "old_name").then_some(placeholder));

                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && matches!(name_placeholder, Some(p) if p.starts_with("#k") && update_expr.contains(&format!("{p} = ")))
                    && matches!(old_name_placeholder, Some(p) if p.starts_with("#rmk") && update_expr.contains(&format!("REMOVE {p}")))
                    && matches!(condition, Some(c) if c == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = RenamedUpdateObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "RENAMEDUPDATE#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: RenamedUpdateObjectData {
                name: Some("new_data".into()),
            },
        };

        util.update_item(&update_item).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_removes_renamed_field_when_removing_canonical_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, _, keys, condition| {
                let name_placeholder = keys
                    .iter()
                    .find_map(|(placeholder, key)| (key == "name").then_some(placeholder));
                let old_name_placeholder = keys
                    .iter()
                    .find_map(|(placeholder, key)| (key == "old_name").then_some(placeholder));

                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && matches!(name_placeholder, Some(p) if p.starts_with("#rmk") && update_expr.contains(p.as_str()))
                    && matches!(old_name_placeholder, Some(p) if p.starts_with("#rmk") && update_expr.contains(p.as_str()))
                    && matches!(condition, Some(c) if c == "attribute_exists(pk)")
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = RenamedUpdateObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "RENAMEDUPDATE#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: RenamedUpdateObjectData { name: None },
        };

        util.update_item(&update_item).await.unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_transaction_matches_legacy_renamed_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ABC#123".to_string()),
                    "sk".to_string() => AttributeValue::S("RENAMEDUPDATE#321".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(collection! {
                        "pk".to_string() => AttributeValue::S("ABC#123".to_string()),
                        "sk".to_string() => AttributeValue::S("RENAMEDUPDATE#321".to_string()),
                        "old_name".to_string() => AttributeValue::S("old_data".to_string()),
                    }))
                    .build())
            });
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && keys.get("#c1").unwrap() == "name"
                    && keys.get("#c1r").unwrap() == "old_name"
                    && values.get(":cv1").unwrap().as_s().unwrap() == "old_data"
                    && values.get(":cn1").unwrap().as_s().unwrap() == "NULL"
                    && matches!(condition, Some(c)
                        if c.contains("attribute_exists(pk)")
                            && c.contains("(attribute_exists(#c1) AND NOT attribute_type(#c1, :cn1))")
                            && c.contains("(attribute_not_exists(#c1) OR attribute_type(#c1, :cn1))")
                            && c.contains("#c1 = :cv1")
                            && c.contains("#c1r = :cv1")
                    )
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let result = util
            .update_item_transaction::<RenamedUpdateObject>(
                PkSk {
                    pk: "ABC#123".to_string(),
                    sk: "RENAMEDUPDATE#321".to_string(),
                },
                |item| {
                    let Some(mut item) = item else {
                        return Err(DynamoNotFound::new());
                    };
                    assert_eq!(item.name, Some("old_data".to_string()));
                    item.name = Some("new_data".to_string());
                    Ok(item)
                },
            )
            .await
            .unwrap();

        assert_eq!(result.data.name, Some("new_data".to_string()));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_field_is_some_checks_legacy_renamed_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && keys.get("#u1p1").unwrap() == "name"
                    && keys.get("#u1rp1").unwrap() == "old_name"
                    && values.get(":u1n").unwrap().as_s().unwrap() == "NULL"
                    && matches!(condition, Some(c)
                        if c.contains("attribute_exists(pk)")
                            && c.contains("(attribute_exists(#u1p1) AND NOT attribute_type(#u1p1, :u1n))")
                            && c.contains("(attribute_not_exists(#u1p1) OR attribute_type(#u1p1, :u1n))")
                            && c.contains("(attribute_exists(#u1rp1) AND NOT attribute_type(#u1rp1, :u1n))")
                    )
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = RenamedUpdateObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "RENAMEDUPDATE#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: RenamedUpdateObjectData {
                name: Some("new_data".into()),
            },
        };

        util.update_item_with_conditions(
            &update_item,
            vec![UpdateCondition::FieldIsSome("name".into())],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_field_is_some_checks_nested_legacy_renamed_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDNESTEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && keys.get("#u1p1").unwrap() == "profile"
                    && keys.get("#u1p2").unwrap() == "name"
                    && keys.get("#u1rp1").unwrap() == "old_profile"
                    && keys.get("#u1rp2").unwrap() == "name"
                    && values.get(":u1n").unwrap().as_s().unwrap() == "NULL"
                    && matches!(condition, Some(c)
                        if c.contains("attribute_exists(pk)")
                            && c.contains("(attribute_exists(#u1p1.#u1p2) AND NOT attribute_type(#u1p1.#u1p2, :u1n))")
                            && c.contains("(attribute_not_exists(#u1p1.#u1p2) OR attribute_type(#u1p1.#u1p2, :u1n))")
                            && c.contains("(attribute_exists(#u1rp1.#u1rp2) AND NOT attribute_type(#u1rp1.#u1rp2, :u1n))")
                    )
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = RenamedNestedUpdateObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "RENAMEDNESTEDUPDATE#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: RenamedNestedUpdateObjectData {
                profile: Some(RenamedNestedProfile {
                    name: Some("new_data".into()),
                }),
            },
        };

        util.update_item_with_conditions(
            &update_item,
            vec![UpdateCondition::FieldIsSome("profile.name".into())],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_field_is_none_checks_nested_legacy_renamed_field() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "RENAMEDNESTEDUPDATE#321"
                    && update_expr.contains("SET ")
                    && update_expr.contains(" REMOVE ")
                    && keys.get("#u1p1").unwrap() == "profile"
                    && keys.get("#u1p2").unwrap() == "name"
                    && keys.get("#u1rp1").unwrap() == "old_profile"
                    && keys.get("#u1rp2").unwrap() == "name"
                    && values.get(":u1n").unwrap().as_s().unwrap() == "NULL"
                    && matches!(condition, Some(c)
                        if c.contains("attribute_exists(pk)")
                            && c.contains("(attribute_not_exists(#u1p1.#u1p2) OR attribute_type(#u1p1.#u1p2, :u1n))")
                            && c.contains("(attribute_not_exists(#u1rp1.#u1rp2) OR attribute_type(#u1rp1.#u1rp2, :u1n))")
                    )
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = RenamedNestedUpdateObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "RENAMEDNESTEDUPDATE#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: RenamedNestedUpdateObjectData {
                profile: Some(RenamedNestedProfile { name: None }),
            },
        };

        util.update_item_with_conditions(
            &update_item,
            vec![UpdateCondition::FieldIsNone("profile.name".into())],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_update_item_partitioned_singleton_rejected() {
        let backend = MockDynamoBackend::new();
        let util = build_util(backend).await;
        let err = util
            .update_item(&PartitionedSingleton {
                id: PkSk {
                    pk: "ROOT".to_string(),
                    sk: "@PARTSINGLE".to_string(),
                },
                data: PartitionedSingletonData {
                    val: "hello".to_string(),
                    num: 1,
                },
                auto_fields: AutoFields::default(),
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Property-level operations"));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_with_condition_field_is_none() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2, #k3 = :v3"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && values.get(":v3").is_some()
                    && values.get(":u1n").unwrap().as_s().unwrap() == "NULL"
                    && {
                        let mut v = vec![
                            keys.get("#k1").unwrap(),
                            keys.get("#k2").unwrap(),
                            keys.get("#k3").unwrap(),
                        ];
                        v.sort();
                        v
                    } == vec![
                        &"updated_at".to_string(),
                        &"val_non_null".to_string(),
                        &"val_nullable".to_string(),
                    ]
                    && keys.get("#rmk1").is_none()
                    && keys.get("#u1p1").unwrap() == "val_nullable"
                    && *condition
                        == Some(
                            "attribute_exists(pk) AND (attribute_not_exists(#u1p1) OR \
                             attribute_type(#u1p1, :u1n))"
                                .to_string(),
                        )
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let update_item = TestDynamoObject {
            id: PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            auto_fields: AutoFields::default(),
            data: TestDynamoObjectData {
                val_non_null: "new_data".into(),
                val_nullable: Some("claimed".into()),
            },
        };

        util.update_item_with_conditions(
            &update_item,
            vec![UpdateCondition::FieldIsNone("val_nullable".into())],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_transaction_existing() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("ABC#123".to_string()),
                    "sk".to_string() => AttributeValue::S("TEST#321".to_string())
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _| {
                Ok(GetItemOutput::builder()
                    .set_item(Some(collection! {
                        // ID and unrelated auto fields should not be included
                        // in the fallback condition expression:
                        "pk".to_string() => AttributeValue::S("ABC#123".to_string()),
                        "sk".to_string() => AttributeValue::S("TEST#321".to_string()),
                        "sort".to_string() => AttributeValue::N("0.75".to_string()),

                        // Non-null data fields /should/ be checked for changes
                        // in the transaction update condition expression:
                        "val_non_null".to_string() => AttributeValue::S("old_data".to_string()),
                    }))
                    .build())
            });
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2, #k3 = :v3"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && values.get(":v3").is_some()
                    && {
                        let mut v = vec![
                            keys.get("#k1").unwrap(),
                            keys.get("#k2").unwrap(),
                            keys.get("#k3").unwrap(),
                        ];
                        v.sort();
                        v
                    } == vec![
                        &"updated_at".to_string(),
                        &"val_non_null".to_string(),
                        &"val_nullable".to_string(),
                    ]
                    && keys.get("#rmk1").is_none()
                    && condition.as_ref().is_some_and(|condition| {
                        condition.contains("attribute_exists(pk)")
                            && condition.contains("attribute_not_exists(#u1p1)")
                            && condition.contains("#c1 = :cv1")
                    })
                    && keys.get("#u1p1").unwrap() == "val_nullable"
                    && values.get(":u1n").unwrap().as_s().unwrap() == "NULL"
                    && keys.get("#c1").unwrap() == "val_non_null"
                    && values.get(":cv1").unwrap().as_s().unwrap() == "old_data"
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let result = util
            .update_item_transaction::<TestDynamoObject>(
                PkSk {
                    pk: "ABC#123".to_string(),
                    sk: "TEST#321".to_string(),
                },
                |item| {
                    let Some(mut item) = item else {
                        return Err(DynamoNotFound::new());
                    };
                    item.val_non_null = "new_data".into();
                    item.val_nullable = Some("non_null".into());
                    Ok(item)
                },
            )
            .await;
        assert!(result.is_ok());

        let object_after = result.unwrap();
        assert_eq!(object_after.data.val_non_null, "new_data");
        assert_eq!(object_after.data.val_nullable, Some("non_null".into()));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_update_item_transaction_new() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_get_item()
            .withf(|table, _key, _projection, consistent| table == "my_table" && !consistent)
            .returning(|_, _, _, _| Ok(GetItemOutput::builder().set_item(None).build()));
        backend
            .expect_update_item()
            .withf(|_, id, update_expr, values, keys, condition| {
                id.get("pk").unwrap().as_s().unwrap() == "ABC#123"
                    && id.get("sk").unwrap().as_s().unwrap() == "TEST#321"
                    && update_expr.trim() == "SET #k1 = :v1, #k2 = :v2, #k3 = :v3"
                    && values.get(":v1").is_some()
                    && values.get(":v2").is_some()
                    && values.get(":v3").is_some()
                    && {
                        let mut v = vec![
                            keys.get("#k1").unwrap(),
                            keys.get("#k2").unwrap(),
                            keys.get("#k3").unwrap(),
                        ];
                        v.sort();
                        v
                    } == vec![
                        &"updated_at".to_string(),
                        &"val_non_null".to_string(),
                        &"val_nullable".to_string(),
                    ]
                    && keys.get("#rmk1").is_none()
                    && *condition == Some("attribute_not_exists(pk)".to_string())
                    && keys.get("#c1").is_none()
                    && values.get(":cv1").is_none()
            })
            .returning(|_, _, _, _, _, _| Ok(UpdateItemOutput::builder().build()));

        let util = build_util(backend).await;

        let result = util
            .update_item_transaction::<TestDynamoObject>(
                PkSk {
                    pk: "ABC#123".to_string(),
                    sk: "TEST#321".to_string(),
                },
                |item| {
                    assert!(item.is_none(), "Item should not exist");
                    Ok(TestDynamoObjectData {
                        val_non_null: "new_data".into(),
                        val_nullable: Some("non_null".into()),
                    })
                },
            )
            .await;
        assert!(result.is_ok());

        let object_after = result.unwrap();
        assert_eq!(object_after.data.val_non_null, "new_data");
        assert_eq!(object_after.data.val_nullable, Some("non_null".into()));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_delete_item() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_delete_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("GROUP#123".to_string()),
                    "sk".to_string() => AttributeValue::S("LIST#123#TEST#456".to_string())
                }),
            )
            .returning(|_, _| Ok(DeleteItemOutput::builder().build()));

        let util = build_util(backend).await;

        util.delete_item::<TestDynamoObject>(PkSk {
            pk: "GROUP#123".to_string(),
            sk: "LIST#123#TEST#456".to_string(),
        })
        .await
        .unwrap();
        assert!(matches!(
            util.consistency_overlay.snapshot("my_table").as_slice(),
            [OverlayMutation::Delete(id)]
                if id.pk == "GROUP#123" && id.sk == "LIST#123#TEST#456"
        ));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_delete_item_invalid_type() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_delete_item()
            .with(
                eq("my_table".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    "pk".to_string() => AttributeValue::S("GROUP#123".to_string()),
                    "sk".to_string() => AttributeValue::S("LIST#123#WRONGTYPE#456".to_string())
                }),
            )
            .returning(|_, _| Ok(DeleteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let result = util
            .delete_item::<TestDynamoObject>(PkSk {
                pk: "GROUP#123".to_string(),
                sk: "LIST#123#WRONGTYPE#456".to_string(),
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_delete_item_partitioned_singleton_deletes_placeholder_and_partitions() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_get_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("@PARTSINGLE".to_string()),
                }]),
                eq(None),
                eq(true),
            )
            .returning(|_, _, _, _| {
                Ok(BatchGetItemOutput::builder()
                    .set_responses(Some(collection! {
                        "my_table".to_string() => vec![build_partitioned_placeholder("ROOT", "@PARTSINGLE", 2)],
                    }))
                    .build())
            });
        backend
            .expect_batch_delete_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTSINGLE".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTSINGLE+0".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTSINGLE+1".to_string()),
                    },
                ]),
            )
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.delete_item::<PartitionedSingleton>(PkSk {
            pk: "ROOT".to_string(),
            sk: "@PARTSINGLE".to_string(),
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_delete_item_partitioned_uses_batch_get_and_dedups_ids() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_get_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[a]".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[b]".to_string()),
                    },
                ]),
                eq(None),
                eq(true),
            )
            .returning(|_, _, _, _| {
                Ok(BatchGetItemOutput::builder()
                    .set_responses(Some(collection! {
                        "my_table".to_string() => vec![
                            build_partitioned_placeholder("ROOT", "@PARTINDEX[a]", 2),
                            build_partitioned_placeholder("ROOT", "@PARTINDEX[b]", 1),
                        ],
                    }))
                    .build())
            });
        backend
            .expect_batch_delete_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[a]".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[a]+0".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[a]+1".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[b]".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                        "sk".to_string() => AttributeValue::S("@PARTINDEX[b]+0".to_string()),
                    },
                ]),
            )
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.batch_delete_item::<PartitionedIndexedSingleton>(vec![
            PkSk {
                pk: "ROOT".to_string(),
                sk: "@PARTINDEX[a]".to_string(),
            },
            PkSk {
                pk: "ROOT".to_string(),
                sk: "@PARTINDEX[b]".to_string(),
            },
            PkSk {
                pk: "ROOT".to_string(),
                sk: "@PARTINDEX[a]".to_string(),
            },
        ])
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_delete_item() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_delete_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![
                    collection! {
                        "pk".to_string() => AttributeValue::S("ABC#123".to_string()),
                        "sk".to_string() => AttributeValue::S("TEST#321".to_string()),
                    },
                    collection! {
                        "pk".to_string() => AttributeValue::S("DEF#456".to_string()),
                        "sk".to_string() => AttributeValue::S("TEST#654".to_string()),
                    },
                ]),
            )
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let keys = vec![
            PkSk {
                pk: "ABC#123".to_string(),
                sk: "TEST#321".to_string(),
            },
            PkSk {
                pk: "DEF#456".to_string(),
                sk: "TEST#654".to_string(),
            },
        ];

        util.batch_delete_item::<TestDynamoObject>(keys)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_all() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123#TEST#".to_string()),
                }),
                eq(None),
                eq(false),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_item_high_sort().1,
                        build_item_no_data().1,
                        build_item_low_sort().1,
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;
        let result = util
            .query_all::<TestDynamoObject>(&PkSk {
                pk: "ROOT".to_string(),
                sk: "GROUP#123".to_string(),
            })
            .await
            .unwrap();

        assert_eq!(result.len(), 3);

        // Sorted by sort: low_sort, high_sort, no_data
        assert_eq!(result[0].id(), build_item_low_sort().0.id());
        assert_eq!(result[1].id(), build_item_high_sort().0.id());
        assert_eq!(result[2].id(), build_item_no_data().0.id());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_query_all_opt_consistent() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123#TEST#".to_string()),
                }),
                eq(None),
                eq(true),
            )
            .once()
            .returning(|_, _, _, _, _, _| Ok(vec![QueryOutput::builder().build()]));

        let result = build_util(backend)
            .await
            .query_all_opt::<TestDynamoObject>(
                &PkSk {
                    pk: "ROOT".into(),
                    sk: "GROUP#123".into(),
                },
                QueryAllOptions::consistent(),
            )
            .await
            .unwrap();

        assert!(result.is_empty());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_delete_all() {
        let mut backend = MockDynamoBackend::new();

        // Expect query_all, return one child.
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("GROUP#123#TEST#".to_string()),
                }),
                eq(Some("pk, sk".to_string())),
                eq(true),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![build_item_no_data().1]))
                    .build()])
            });

        // Expect batch_delete_item, return success.
        backend
            .expect_batch_delete_item()
            .with(
                eq("my_table".to_string()),
                eq(vec![collection! {
                    "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                    "sk".to_string() => AttributeValue::S("GROUP#123#TEST#1".to_string()),
                }]),
            )
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.batch_delete_all::<TestDynamoObject>(&PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#123".to_string(),
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_delete_all_partitioned_expands_partition_ids() {
        let mut backend = MockDynamoBackend::new();

        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("ROOT".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("@PARTINDEX".to_string()),
                }),
                eq(Some("pk, sk".to_string())),
                eq(true),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        build_partitioned_placeholder("ROOT", "@PARTINDEX[a]", 2),
                        build_partitioned_item("ROOT", "@PARTINDEX[a]+0", "{\"key\":\"a\",\"pa"),
                        build_partitioned_item("ROOT", "@PARTINDEX[a]+1", "yload\":\"one\"}"),
                        build_partitioned_placeholder("ROOT", "@PARTINDEX[b]", 1),
                        build_partitioned_item(
                            "ROOT",
                            "@PARTINDEX[b]+0",
                            "{\"key\":\"b\",\"payload\":\"two\"}",
                        ),
                    ]))
                    .build()])
            });

        backend
            .expect_batch_delete_item()
            .withf(|table, _items| table == "my_table")
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.batch_delete_all::<PartitionedIndexedSingleton>(PkSk::root())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_delete_all_batch_optimized_deletes_raw_batch_rows() {
        let mut backend = MockDynamoBackend::new();

        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val AND begins_with(sk, :sk_val)".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("GROUP#789".to_string()),
                    ":sk_val".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#".to_string()),
                }),
                eq(Some("pk, sk".to_string())),
                eq(true),
            )
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        collection! {
                            "pk".to_string() => AttributeValue::S("GROUP#789".to_string()),
                            "sk".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#0".to_string()),
                        },
                        collection! {
                            "pk".to_string() => AttributeValue::S("GROUP#789".to_string()),
                            "sk".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#1".to_string()),
                        },
                    ]))
                    .build()])
            });

        backend
            .expect_batch_delete_item()
            .withf(|table, items| {
                table == "my_table"
                    && items.len() == 2
                    && items
                        .iter()
                        .all(|item| item.get("pk").unwrap().as_s().unwrap() == "GROUP#789")
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;
        util.batch_delete_all::<BatchOptTopLevelDynamoObject>(&PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#789".to_string(),
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_replace_all_ordered_top_level_children() {
        let mut backend = MockDynamoBackend::new();

        let parent_id = PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#789".to_string(),
        };

        backend
            .expect_query()
            .withf(|table, _index, _cond, _vals, projection, _consistent| {
                table == "my_table" && projection.as_deref() == Some("pk, sk")
            })
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![
                        collection! {
                            "pk".to_string() => AttributeValue::S("GROUP#789".to_string()),
                            "sk".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#0".to_string()),
                            EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                                AttributeValue::M(collection! {
                                    "val".to_string() => AttributeValue::S("old_a".to_string()),
                                }),
                                AttributeValue::M(collection! {
                                    "val".to_string() => AttributeValue::S("old_b".to_string()),
                                }),
                            ]),
                        },
                        collection! {
                            "pk".to_string() => AttributeValue::S("GROUP#789".to_string()),
                            "sk".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#1".to_string()),
                            EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                                AttributeValue::M(collection! {
                                    "val".to_string() => AttributeValue::S("old_c".to_string()),
                                }),
                            ]),
                        },
                    ]))
                    .build()])
            });

        backend
            .expect_batch_delete_item()
            .withf(|table, items| table == "my_table" && items.len() == 2)
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        backend
            .expect_batch_put_item()
            .withf(|table, items| {
                if table != "my_table" {
                    return false;
                }
                if items.is_empty() {
                    return false;
                }

                // Expect 2 batches with ids #0 and #1.
                if items.len() != 2 {
                    return false;
                }
                let mut found0 = false;
                let mut found1 = false;
                for item in items {
                    let pk = item.get("pk").unwrap().as_s().unwrap();
                    if pk != "GROUP#789" {
                        return false;
                    }
                    let sk = item.get("sk").unwrap().as_s().unwrap();
                    if item.contains_key(AUTO_FIELDS_SORT) || item.contains_key(AUTO_FIELDS_TTL) {
                        return false;
                    }
                    match sk.as_str() {
                        "BATCHOPTTOPLEVEL#0" => found0 = true,
                        "BATCHOPTTOPLEVEL#1" => found1 = true,
                        _ => return false,
                    }
                }
                found0 && found1
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let new_items = vec![
            BatchOptTopLevelDynamoObjectData { val: "new1".into() },
            BatchOptTopLevelDynamoObjectData { val: "new2".into() },
            BatchOptTopLevelDynamoObjectData { val: "new3".into() },
        ];

        let result = util
            .batch_replace_all_ordered::<BatchOptTopLevelDynamoObject>(&parent_id, new_items)
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_replace_all_ordered_inline_children() {
        let mut backend = MockDynamoBackend::new();

        let parent_id = PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#456".to_string(),
        };

        backend
            .expect_query()
            .withf(|table, _index, _cond, _vals, projection, _consistent| {
                table == "my_table" && projection.as_deref() == Some("pk, sk")
            })
            .returning(|_, _, _, _, _, _| {
                Ok(vec![
                    QueryOutput::builder()
                        .set_items(Some(vec![
                        collection! {
                            "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                            "sk".to_string() => AttributeValue::S("GROUP#456#BATCHOPTINLINE#OLD0".to_string()),
                            "val".to_string() => AttributeValue::S("old_x".to_string()),
                        },
                        collection! {
                            "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                            "sk".to_string() => AttributeValue::S("GROUP#456#BATCHOPTINLINE#OLD1".to_string()),
                            "val".to_string() => AttributeValue::S("old_y".to_string()),
                        },
                    ]))
                    .build(),
                ])
            });

        backend
            .expect_batch_delete_item()
            .withf(|table, items| table == "my_table" && items.len() == 2)
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        backend
            .expect_batch_put_item()
            .withf(|table, items| {
                if table != "my_table" {
                    return false;
                }
                if items.is_empty() {
                    return false;
                }

                // Expect 11 batches with 2-digit indices (00-10).
                if items.len() != 11 {
                    return false;
                }
                let mut has_00 = false;
                let mut has_10 = false;
                for item in items {
                    let pk = item.get("pk").unwrap().as_s().unwrap();
                    if pk != "ROOT" {
                        return false;
                    }
                    let sk = item.get("sk").unwrap().as_s().unwrap();
                    if !sk.starts_with("GROUP#456#BATCHOPTINLINE#") {
                        return false;
                    }
                    if item.contains_key(AUTO_FIELDS_SORT) || item.contains_key(AUTO_FIELDS_TTL) {
                        return false;
                    }
                    let idx_part = sk.rsplit('#').next().unwrap();
                    if idx_part.len() != 2 {
                        return false;
                    }
                    if idx_part == "00" {
                        has_00 = true;
                    }
                    if idx_part == "10" {
                        has_10 = true;
                    }
                }
                has_00 && has_10
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let new_items = (0..32)
            .map(|i| BatchOptInlineDynamoObjectData {
                val: format!("n{i}"),
            })
            .collect::<Vec<_>>();

        let result = util
            .batch_replace_all_ordered::<BatchOptInlineDynamoObject>(&parent_id, new_items)
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_batch_replace_all_ordered_single_batch() {
        let mut backend = MockDynamoBackend::new();

        let parent_id = PkSk {
            pk: "ROOT".to_string(),
            sk: "GROUP#789".to_string(),
        };

        backend
            .expect_query()
            .withf(|table, _index, _cond, _vals, projection, _consistent| {
                table == "my_table" && projection.as_deref() == Some("pk, sk")
            })
            .returning(|_, _, _, _, _, _| {
                Ok(vec![QueryOutput::builder()
                    .set_items(Some(vec![collection! {
                        "pk".to_string() => AttributeValue::S("GROUP#789".to_string()),
                        "sk".to_string() => AttributeValue::S("BATCHOPTTOPLEVEL#0".to_string()),
                        EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                            AttributeValue::M(collection! {
                                "val".to_string() => AttributeValue::S("old_a".to_string()),
                            }),
                            AttributeValue::M(collection! {
                                "val".to_string() => AttributeValue::S("old_b".to_string()),
                            }),
                        ]),
                    }]))
                    .build()])
            });

        backend
            .expect_batch_delete_item()
            .withf(|table, items| table == "my_table" && items.len() == 1)
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        backend
            .expect_batch_put_item()
            .withf(|table, items| {
                if table != "my_table" {
                    return false;
                }
                if items.len() != 1 {
                    return false;
                }
                let item = items.first().unwrap();
                let pk = item.get("pk").unwrap().as_s().unwrap();
                if pk != "GROUP#789" {
                    return false;
                }
                let sk = item.get("sk").unwrap().as_s().unwrap();
                if sk != "BATCHOPTTOPLEVEL#-" {
                    return false;
                }
                if item.contains_key(AUTO_FIELDS_SORT) || item.contains_key(AUTO_FIELDS_TTL) {
                    return false;
                }
                true
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let util = build_util(backend).await;

        let new_items = vec![
            BatchOptTopLevelDynamoObjectData { val: "new1".into() },
            BatchOptTopLevelDynamoObjectData { val: "new2".into() },
        ];

        let result = util
            .batch_replace_all_ordered::<BatchOptTopLevelDynamoObject>(&parent_id, new_items)
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_full_table_scan_simple() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_scan()
            .with(eq("my_table".to_string()), eq(false))
            .returning(|_, _| {
                Ok(vec![ScanOutput::builder()
                    .set_items(Some(vec![
                        build_item_low_sort().1.clone(),
                        build_item_high_sort().1.clone(),
                    ]))
                    .build()])
            });

        let util = build_util(backend).await;
        let result = util.raw_full_table_scan().await.unwrap();

        // Should be exactly as returned by Dynamo (no sort/expansion), and in the same order.
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], build_item_low_sort().1);
        assert_eq!(result[1], build_item_high_sort().1);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_full_table_scan_with_pages_and_no_expand() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_scan()
            .with(eq("my_table".to_string()), eq(false))
            .returning(|_, _| {
                Ok(vec![
                    ScanOutput::builder()
                        .set_items(Some(vec![build_item_no_data().1.clone()]))
                        .build(),
                    ScanOutput::builder()
                        .set_items(Some(vec![collection! {
                            "pk".to_string() => AttributeValue::S("ROOT".to_string()),
                            "sk".to_string() => AttributeValue::S("GROUP#000#BATCH".to_string()),
                            EXPAND_DATA_RESERVED_KEY.to_string() => AttributeValue::L(vec![
                                AttributeValue::M(build_item_high_sort().1.clone()),
                                AttributeValue::M(build_item_low_sort().1.clone()),
                            ]),
                        }]))
                        .build(),
                ])
            });

        let util = build_util(backend).await;
        let result = util.raw_full_table_scan().await.unwrap();

        // Expansion should not occur: we expect exactly 2 items.
        assert_eq!(result.len(), 2);
        // First item should be the exact no-data item.
        assert_eq!(result[0], build_item_no_data().1);
        // Second item should still contain the EXPAND_RESERVED_KEY as a list.
        let second = &result[1];
        assert!(second.get(EXPAND_DATA_RESERVED_KEY).is_some());
        assert!(matches!(
            second.get(EXPAND_DATA_RESERVED_KEY).unwrap(),
            AttributeValue::L(_)
        ));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_put_retries_only_unprocessed_items() {
        let first = build_item_low_sort().1;
        let second = build_item_high_sort().1;
        let calls = Arc::new(AtomicUsize::new(0));
        let mut backend = MockDynamoBackend::new();
        backend.expect_batch_put_item().times(2).returning({
            let calls = calls.clone();
            let second = second.clone();
            move |table, items| {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                if call == 0 {
                    assert_eq!(items.len(), 2);
                    let request = WriteRequest::builder()
                        .put_request(
                            PutRequest::builder()
                                .set_item(Some(second.clone()))
                                .build()
                                .unwrap(),
                        )
                        .build();
                    Ok(BatchWriteItemOutput::builder()
                        .set_unprocessed_items(Some(HashMap::from([(table, vec![request])])))
                        .build())
                } else {
                    assert_eq!(items, vec![second.clone()]);
                    Ok(BatchWriteItemOutput::builder().build())
                }
            }
        });

        let util = build_util(backend).await;
        util.raw_batch_put_item(vec![first, second]).await.unwrap();
        assert_eq!(util.consistency_overlay.snapshot("my_table").len(), 2);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_get_retries_only_unprocessed_items() {
        let first = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#first".into(),
        };
        let second = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#second".into(),
        };
        let second_key: HashMap<String, AttributeValue> = collection! {
            "pk".to_string() => AttributeValue::S(second.pk.clone()),
            "sk".to_string() => AttributeValue::S(second.sk.clone()),
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut backend = MockDynamoBackend::new();
        backend.expect_batch_get_item().times(2).returning({
            let calls = calls.clone();
            let second_key = second_key.clone();
            move |table, keys, _, consistent_read| {
                assert!(!consistent_read);
                let call = calls.fetch_add(1, Ordering::Relaxed);
                if call == 0 {
                    assert_eq!(keys.len(), 2);
                    Ok(BatchGetItemOutput::builder()
                        .set_unprocessed_keys(Some(HashMap::from([(
                            table,
                            KeysAndAttributes::builder()
                                .set_keys(Some(vec![second_key.clone()]))
                                .build()
                                .unwrap(),
                        )])))
                        .build())
                } else {
                    assert_eq!(keys, vec![second_key.clone()]);
                    Ok(BatchGetItemOutput::builder().build())
                }
            }
        });

        build_util(backend)
            .await
            .raw_batch_get_ids(vec![first, second], None, false)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_delete_retries_only_unprocessed_items() {
        let first = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#first".into(),
        };
        let second = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#second".into(),
        };
        let second_key: HashMap<String, AttributeValue> = collection! {
            "pk".to_string() => AttributeValue::S(second.pk.clone()),
            "sk".to_string() => AttributeValue::S(second.sk.clone()),
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut backend = MockDynamoBackend::new();
        backend.expect_batch_delete_item().times(2).returning({
            let calls = calls.clone();
            let second_key = second_key.clone();
            move |table, keys| {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                if call == 0 {
                    assert_eq!(keys.len(), 2);
                    let request = WriteRequest::builder()
                        .delete_request(
                            DeleteRequest::builder()
                                .set_key(Some(second_key.clone()))
                                .build()
                                .unwrap(),
                        )
                        .build();
                    Ok(BatchWriteItemOutput::builder()
                        .set_unprocessed_items(Some(HashMap::from([(table, vec![request])])))
                        .build())
                } else {
                    assert_eq!(keys, vec![second_key.clone()]);
                    Ok(BatchWriteItemOutput::builder().build())
                }
            }
        });

        let util = build_util(backend).await;
        util.raw_batch_delete_ids(vec![first, second])
            .await
            .unwrap();
        assert_eq!(util.consistency_overlay.snapshot("my_table").len(), 2);
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_delete_ignores_duplicate_ids() {
        let first = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#first".into(),
        };
        let second = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#second".into(),
        };
        let first_key: HashMap<String, AttributeValue> = collection! {
            "pk".to_string() => AttributeValue::S(first.pk.clone()),
            "sk".to_string() => AttributeValue::S(first.sk.clone()),
        };
        let second_key: HashMap<String, AttributeValue> = collection! {
            "pk".to_string() => AttributeValue::S(second.pk.clone()),
            "sk".to_string() => AttributeValue::S(second.sk.clone()),
        };
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_delete_item()
            .times(1)
            .withf(move |_, keys| {
                keys.len() == 2 && keys.contains(&first_key) && keys.contains(&second_key)
            })
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        build_util(backend)
            .await
            .raw_batch_delete_ids(vec![first.clone(), second, first])
            .await
            .unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_delete_partition_deletes_physical_rows() {
        let expected_keys = vec![
            collection! {
                "pk".to_string() => AttributeValue::S("PARENT#1".to_string()),
                "sk".to_string() => AttributeValue::S("ORDINARY#1".to_string()),
            },
            collection! {
                "pk".to_string() => AttributeValue::S("PARENT#1".to_string()),
                "sk".to_string() => AttributeValue::S("BATCH#0".to_string()),
            },
            collection! {
                "pk".to_string() => AttributeValue::S("PARENT#1".to_string()),
                "sk".to_string() => AttributeValue::S("@EXT[item]".to_string()),
            },
            collection! {
                "pk".to_string() => AttributeValue::S("PARENT#1".to_string()),
                "sk".to_string() => AttributeValue::S("@EXT[item]+0".to_string()),
            },
        ];
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .with(
                eq("my_table".to_string()),
                eq(None),
                eq("pk = :pk_val".to_string()),
                eq::<HashMap<String, AttributeValue>>(collection! {
                    ":pk_val".to_string() => AttributeValue::S("PARENT#1".to_string()),
                }),
                eq(Some("pk, sk".to_string())),
                eq(true),
            )
            .returning({
                let expected_keys = expected_keys.clone();
                move |_, _, _, _, _, _| {
                    Ok(vec![
                        QueryOutput::builder()
                            .set_items(Some(expected_keys[..2].to_vec()))
                            .build(),
                        QueryOutput::builder()
                            .set_items(Some(expected_keys[2..].to_vec()))
                            .build(),
                    ])
                }
            });
        backend
            .expect_batch_delete_item()
            .with(eq("my_table".to_string()), eq(expected_keys))
            .returning(|_, _| Ok(BatchWriteItemOutput::builder().build()));

        let deleted = build_util(backend)
            .await
            .raw_batch_delete_partition("PARENT#1".to_string())
            .await
            .unwrap();
        assert_eq!(deleted.row_count, 4);
        assert_eq!(
            deleted.object_labels,
            HashSet::from([
                "ORDINARY".to_string(),
                "BATCH".to_string(),
                "EXT".to_string()
            ])
        );
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_delete_partition_accepts_empty_partition() {
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_query()
            .withf(|_, _, _, _, _, consistent_read| *consistent_read)
            .returning(|_, _, _, _, _, _| Ok(vec![QueryOutput::builder().set_items(None).build()]));
        backend.expect_batch_delete_item().times(0);

        let deleted = build_util(backend)
            .await
            .raw_batch_delete_partition("PARENT#1".to_string())
            .await
            .unwrap();
        assert_eq!(deleted.row_count, 0);
        assert!(deleted.object_labels.is_empty());
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_put_errors_after_three_unprocessed_retries() {
        let item = build_item_low_sort().1;
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_put_item()
            .times(4)
            .returning(|table, items| {
                let request = WriteRequest::builder()
                    .put_request(
                        PutRequest::builder()
                            .set_item(Some(items[0].clone()))
                            .build()
                            .unwrap(),
                    )
                    .build();
                Ok(BatchWriteItemOutput::builder()
                    .set_unprocessed_items(Some(HashMap::from([(table, vec![request])])))
                    .build())
            });

        let error = build_util(backend)
            .await
            .raw_batch_put_item(vec![item])
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("batch put still had 1 unprocessed items after 3 retries"));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_get_errors_after_three_unprocessed_retries() {
        let id = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#one".into(),
        };
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_get_item()
            .times(4)
            .returning(|table, keys, _, consistent_read| {
                assert!(!consistent_read);
                Ok(BatchGetItemOutput::builder()
                    .set_unprocessed_keys(Some(HashMap::from([(
                        table,
                        KeysAndAttributes::builder()
                            .set_keys(Some(keys))
                            .build()
                            .unwrap(),
                    )])))
                    .build())
            });

        let error = build_util(backend)
            .await
            .raw_batch_get_ids(vec![id], None, false)
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("batch read still had 1 unprocessed items after 3 retries"));
    }

    #[tokio::test]
    #[allow(
        clippy::result_large_err,
        reason = "the mocked backend's closures return the AWS SDK's error type"
    )]
    async fn test_raw_batch_delete_errors_after_three_unprocessed_retries() {
        let id = PkSk {
            pk: "ROOT".into(),
            sk: "TEST#one".into(),
        };
        let mut backend = MockDynamoBackend::new();
        backend
            .expect_batch_delete_item()
            .times(4)
            .returning(|table, keys| {
                let request = WriteRequest::builder()
                    .delete_request(
                        DeleteRequest::builder()
                            .set_key(Some(keys[0].clone()))
                            .build()
                            .unwrap(),
                    )
                    .build();
                Ok(BatchWriteItemOutput::builder()
                    .set_unprocessed_items(Some(HashMap::from([(table, vec![request])])))
                    .build())
            });

        let error = build_util(backend)
            .await
            .raw_batch_delete_ids(vec![id])
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("batch delete still had 1 unprocessed items after 3 retries"));
    }
}

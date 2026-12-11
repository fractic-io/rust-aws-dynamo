//! Series of type-safe CRUD operation wrappers.

use std::{collections::HashSet, marker::PhantomData, sync::Arc};

use async_trait::async_trait;
use fractic_server_error::ServerError;

use crate::{
    errors::DynamoNotFound,
    ext::bundling::{Bundler, DynamoBundle, DynamoBundlePolicy, DynamoImportResult, ImportMode},
    schema::{identifiers::place_terminal_segment, DynamoObject, PkSk},
    util::{DynamoInsertPosition, DynamoMap, DynamoUtil},
};

/// Trait that must be implemented to use type-safe CRUD operation wrappers.
#[async_trait]
pub trait DynamoCrudAlgorithms: Send + Sync {
    async fn recursive_delete(&self, id: PkSk) -> Result<(), ServerError>;

    async fn recursive_delete_archived(&self, id: PkSk) -> Result<(), ServerError> {
        // Default implementation: redirect to standard recursive delete.
        self.recursive_delete(id).await
    }

    /// Registers the objects and relationships allowed in Dynamo bundles.
    /// The empty default rejects every object type.
    fn bundle_policy(&self, _policy: &mut DynamoBundlePolicy) {}

    /// Can be overridden to trigger additional cleanup for stale rows that
    /// ImportMode::Replace plans to delete (i.e. present in source but not in
    /// bundle being imported). The bundling logic itself handles deletion, but
    /// this hook gives the chance for custom additional / external cleanup for
    /// out-of-table data.
    async fn bundle_external_data_cleanup(
        &self,
        _stale_rows: &[DynamoMap],
    ) -> Result<(), ServerError> {
        Ok(())
    }
}

/// Marker trait used to validate whether a given type is a valid parent of `O`.
/// Multiple valid parents are supported.
///
/// Example:
/// ```rust,ignore
/// struct Parent1;
/// struct Parent2;
/// struct Child;
///
/// impl ParentOf<Child> for Parent1 {}
/// impl ParentOf<Child> for Parent2 {}
/// ```
pub trait ParentOf<O: DynamoObject>: DynamoObject {}

/// Type-safe accessor for CRUD operations on a root object.
pub struct ManageRootUnordered<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageRootUnordered<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add(&self, data: O::Data) -> Result<O, ServerError> {
        self.dynamo_util.create_item::<O>(PkSk::root(), data).await
    }

    pub async fn batch_add(&self, data: Vec<O::Data>) -> Result<Vec<O>, ServerError> {
        self.dynamo_util
            .batch_create_item::<O>(PkSk::root(), data)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete(&self, items: Vec<O>) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                None,
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_replace(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(None, bundle, ImportMode::Replace, valid_out_of_table_refs)
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all(&self) -> Result<Vec<O>, ServerError> {
        self.dynamo_util.query_all::<O>(PkSk::root()).await
    }

    pub async fn batch_delete_all(&self) -> Result<(), ServerError> {
        self.dynamo_util.batch_delete_all::<O>(PkSk::root()).await
    }
}

/// Type-safe accessor for CRUD operations on a root object with children.
pub struct ManageRootUnorderedWithChildren<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    use_archive_algorithms: bool,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageRootUnorderedWithChildren<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            use_archive_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add(&self, data: O::Data) -> Result<O, ServerError> {
        self.dynamo_util.create_item::<O>(PkSk::root(), data).await
    }

    pub async fn batch_add(&self, data: Vec<O::Data>) -> Result<Vec<O>, ServerError> {
        self.dynamo_util
            .batch_create_item::<O>(PkSk::root(), data)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        if self.use_archive_algorithms {
            self.crud_algorithms
                .recursive_delete_archived(item.id().clone())
                .await?;
        } else {
            self.crud_algorithms
                .recursive_delete(item.id().clone())
                .await?;
        }
        Ok(item.into_data())
    }

    pub async fn delete_non_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete_non_recursive(
        &self,
        items: Vec<O>,
    ) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export_deep(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import_deep(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                None,
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_deep_replace(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(None, bundle, ImportMode::Replace, valid_out_of_table_refs)
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all(&self) -> Result<Vec<O>, ServerError> {
        self.dynamo_util.query_all::<O>(PkSk::root()).await
    }

    pub async fn batch_delete_all_non_recursive(&self) -> Result<(), ServerError> {
        self.dynamo_util.batch_delete_all::<O>(PkSk::root()).await
    }
}

/// Type-safe accessor for CRUD operations on a root singleton object.
pub struct ManageRootSingleton<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageRootSingleton<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(Self::id_for()).await
    }

    pub async fn get(&self) -> Result<O, ServerError> {
        self.find().await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn set(&self, data: O::Data) -> Result<O, ServerError> {
        self.dynamo_util.create_item::<O>(PkSk::root(), data).await
    }

    pub async fn delete(&self) -> Result<(), ServerError> {
        self.dynamo_util.delete_item::<O>(Self::id_for()).await
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import_replace(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(None, bundle, ImportMode::Replace, valid_out_of_table_refs)
            .await
    }

    // Helpers:
    // -----------------------------------------------------------------------

    fn id_for() -> PkSk {
        place_terminal_segment::<O>(PkSk::root(), &format!("@{}", O::id_label()))
    }
}

/// Type-safe accessor for CRUD operations on a root indexed singleton object.
pub struct ManageRootIndexedSingleton<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageRootIndexedSingleton<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, key: &str) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(Self::id_for(key)).await
    }

    pub async fn get(&self, key: &str) -> Result<O, ServerError> {
        self.find(key).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn set(&self, data: O::Data) -> Result<O, ServerError> {
        self.dynamo_util.create_item::<O>(PkSk::root(), data).await
    }

    pub async fn batch_set(&self, data: Vec<O::Data>) -> Result<Vec<O>, ServerError> {
        self.dynamo_util
            .batch_create_item::<O>(PkSk::root(), data)
            .await
    }

    pub async fn delete(&self, key: &str) -> Result<(), ServerError> {
        self.dynamo_util.delete_item::<O>(Self::id_for(key)).await
    }

    pub async fn batch_delete(&self, keys: Vec<&str>) -> Result<(), ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(keys.iter().map(|key| Self::id_for(key)).collect())
            .await
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import_replace(
        &self,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(None, bundle, ImportMode::Replace, valid_out_of_table_refs)
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all(&self) -> Result<Vec<O>, ServerError> {
        self.dynamo_util.query_all::<O>(PkSk::root()).await
    }

    pub async fn batch_delete_all(&self) -> Result<(), ServerError> {
        self.dynamo_util.batch_delete_all::<O>(PkSk::root()).await
    }

    // Helpers:
    // -----------------------------------------------------------------------

    fn id_for(key: &str) -> PkSk {
        place_terminal_segment::<O>(PkSk::root(), &format!("@{}[{key}]", O::id_label()))
    }
}

/// Type-safe accessor for CRUD operations on an ordered child object (i.e. has
/// a parent, and whose `add` and `batch_add` operations should use more costly
/// sort-key-based insertion).
pub struct ManageChildOrdered<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildOrdered<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add<P>(
        &self,
        parent: &P,
        data: O::Data,
        after: Option<&O>,
    ) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let insert_position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        self.dynamo_util
            .create_item_ordered::<O>(parent.id(), data, insert_position)
            .await
    }

    pub async fn batch_add<P>(
        &self,
        parent: &P,
        data: Vec<O::Data>,
        after: Option<&O>,
    ) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let insert_position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        self.dynamo_util
            .batch_create_item_ordered::<O>(parent.id(), data, insert_position)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete(&self, items: Vec<O>) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        after: Option<&O>,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New {
                    position: Some(position),
                },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }
}

/// Type-safe accessor for CRUD operations on an ordered child object, which
/// itself also has children.
pub struct ManageChildOrderedWithChildren<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    use_archive_algorithms: bool,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildOrderedWithChildren<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            use_archive_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add<P>(
        &self,
        parent: &P,
        data: O::Data,
        after: Option<&O>,
    ) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let insert_position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        self.dynamo_util
            .create_item_ordered::<O>(parent.id(), data, insert_position)
            .await
    }

    pub async fn batch_add<P>(
        &self,
        parent: &P,
        data: Vec<O::Data>,
        after: Option<&O>,
    ) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let insert_position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        self.dynamo_util
            .batch_create_item_ordered::<O>(parent.id(), data, insert_position)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        if self.use_archive_algorithms {
            self.crud_algorithms
                .recursive_delete_archived(item.id().clone())
                .await?;
        } else {
            self.crud_algorithms
                .recursive_delete(item.id().clone())
                .await?;
        }
        Ok(item.into_data())
    }

    pub async fn delete_non_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete_non_recursive(
        &self,
        items: Vec<O>,
    ) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export_deep(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import_deep<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        after: Option<&O>,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        let position = after.map_or(DynamoInsertPosition::Last, |item| {
            DynamoInsertPosition::After(item.id().clone())
        });
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New {
                    position: Some(position),
                },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_deep_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all_non_recursive<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }
}

/// Type-safe accessor for CRUD operations on an unordered child object (i.e.
/// has a parent, and whose order should be based directly on the ID logic,
/// avoiding costly sort-key determination).
pub struct ManageChildUnordered<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildUnordered<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add<P>(&self, parent: &P, data: O::Data) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.create_item::<O>(parent.id(), data).await
    }

    pub async fn batch_add<P>(&self, parent: &P, data: Vec<O::Data>) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .batch_create_item::<O>(parent.id(), data)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete(&self, items: Vec<O>) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }
}

/// Type-safe accessor for CRUD operations on an unordered child object, which
/// itself also has children.
pub struct ManageChildUnorderedWithChildren<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    use_archive_algorithms: bool,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildUnorderedWithChildren<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            use_archive_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find(&self, id: PkSk) -> Result<Option<O>, ServerError> {
        self.dynamo_util.get_item::<O>(id).await
    }

    pub async fn get(&self, id: PkSk) -> Result<O, ServerError> {
        self.find(id).await?.ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn add<P>(&self, parent: &P, data: O::Data) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.create_item::<O>(parent.id(), data).await
    }

    pub async fn batch_add<P>(&self, parent: &P, data: Vec<O::Data>) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .batch_create_item::<O>(parent.id(), data)
            .await
    }

    pub async fn update(&self, item: &O) -> Result<(), ServerError> {
        self.dynamo_util.update_item(item).await
    }

    pub async fn delete_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        if self.use_archive_algorithms {
            self.crud_algorithms
                .recursive_delete_archived(item.id().clone())
                .await?;
        } else {
            self.crud_algorithms
                .recursive_delete(item.id().clone())
                .await?;
        }
        Ok(item.into_data())
    }

    pub async fn delete_non_recursive(&self, item: O) -> Result<O::Data, ServerError> {
        self.dynamo_util.delete_item::<O>(item.id().clone()).await?;
        Ok(item.into_data())
    }

    pub async fn batch_delete_non_recursive(
        &self,
        items: Vec<O>,
    ) -> Result<Vec<O::Data>, ServerError> {
        self.dynamo_util
            .batch_delete_item::<O>(items.iter().map(|i| i.id().clone()).collect())
            .await?;
        Ok(items.into_iter().map(DynamoObject::into_data).collect())
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export_deep(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import_deep<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_deep_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all_non_recursive<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }
}

/// Type-safe accessor for CRUD operations on a child with
/// IdLogic::BatchOptimized.
pub struct ManageChildBatch<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    _crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildBatch<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        _crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            _crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Batch operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }

    pub async fn batch_replace_all_ordered<P>(
        &self,
        parent: &P,
        data: Vec<O::Data>,
    ) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .batch_replace_all_ordered::<O>(parent.id(), data)
            .await
    }
}

/// Type-safe accessor for CRUD operations on a singleton child object.
pub struct ManageChildSingleton<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildSingleton<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find<P>(&self, parent: &P) -> Result<Option<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.get_item::<O>(Self::id_for(parent)).await
    }

    pub async fn get<P>(&self, parent: &P) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.find(parent)
            .await?
            .ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn set<P>(&self, parent: &P, data: O::Data) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.create_item::<O>(parent.id(), data).await
    }

    pub async fn delete<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .delete_item::<O>(Self::id_for(parent))
            .await
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Helpers:
    // -----------------------------------------------------------------------

    fn id_for<P>(parent: &P) -> PkSk
    where
        P: DynamoObject + ParentOf<O>,
    {
        place_terminal_segment::<O>(parent.id(), &format!("@{}", O::id_label()))
    }
}

/// Type-safe accessor for CRUD operations on an indexed singleton child object.
pub struct ManageChildIndexedSingleton<O: DynamoObject> {
    dynamo_util: Arc<DynamoUtil>,
    crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
    _phantom: PhantomData<O>,
}

impl<O: DynamoObject> ManageChildIndexedSingleton<O> {
    pub fn new(
        dynamo_util: Arc<DynamoUtil>,
        crud_algorithms: Arc<dyn DynamoCrudAlgorithms>,
        _use_archive_algorithms: bool,
    ) -> Self {
        Self {
            dynamo_util,
            crud_algorithms,
            _phantom: PhantomData::<O>,
        }
    }

    // Item operations:
    // -----------------------------------------------------------------------

    pub async fn find<P>(&self, parent: &P, key: &str) -> Result<Option<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .get_item::<O>(Self::id_for(parent, key))
            .await
    }

    pub async fn get<P>(&self, parent: &P, key: &str) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.find(parent, key)
            .await?
            .ok_or_else(|| DynamoNotFound::new())
    }

    pub async fn set<P>(&self, parent: &P, data: O::Data) -> Result<O, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.create_item::<O>(parent.id(), data).await
    }

    pub async fn batch_set<P>(&self, parent: &P, data: Vec<O::Data>) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .batch_create_item::<O>(parent.id(), data)
            .await
    }

    pub async fn delete<P>(&self, parent: &P, key: &str) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .delete_item::<O>(Self::id_for(parent, key))
            .await
    }

    pub async fn batch_delete<P>(&self, parent: &P, keys: Vec<&str>) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util
            .batch_delete_item::<O>(keys.iter().map(|key| Self::id_for(parent, key)).collect())
            .await
    }

    // Bundling operations:
    // -----------------------------------------------------------------------

    pub async fn export(&self, item: O) -> Result<DynamoBundle, ServerError> {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .export(item)
            .await
    }

    pub async fn import<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::New { position: None },
                valid_out_of_table_refs,
            )
            .await
    }

    pub async fn import_replace<P>(
        &self,
        parent: &P,
        bundle: DynamoBundle,
        valid_out_of_table_refs: Option<&HashSet<PkSk>>,
    ) -> Result<DynamoImportResult, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        Bundler::new(&self.dynamo_util, &*self.crud_algorithms)
            .import::<O>(
                Some(parent.id()),
                bundle,
                ImportMode::Replace,
                valid_out_of_table_refs,
            )
            .await
    }

    // Global operations:
    // -----------------------------------------------------------------------

    pub async fn query_all<P>(&self, parent: &P) -> Result<Vec<O>, ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.query_all::<O>(parent.id()).await
    }

    pub async fn batch_delete_all<P>(&self, parent: &P) -> Result<(), ServerError>
    where
        P: DynamoObject + ParentOf<O>,
    {
        self.dynamo_util.batch_delete_all::<O>(parent.id()).await
    }

    // Helpers:
    // -----------------------------------------------------------------------

    fn id_for<P>(parent: &P, key: &str) -> PkSk
    where
        P: DynamoObject + ParentOf<O>,
    {
        place_terminal_segment::<O>(parent.id(), &format!("@{}[{key}]", O::id_label()))
    }
}

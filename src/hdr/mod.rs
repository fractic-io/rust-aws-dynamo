//! The crate's public interface. Every name a client imports is listed here
//! and reached at the crate root; the macros (`dynamo_object!`,
//! `phantom_object!`, `query_generic!`, `with_impl_display!`,
//! `with_maybe_committed_scaffolding!`) are exported there by
//! `#[macro_export]`.

// The util.
// ----------------------------------------------------------------------------

pub use crate::util::{
    BatchDeletePartitionResult, CreateOptions, CreateToken, DynamoCancellation, DynamoGenericQuery,
    DynamoGenericQueryIndex, DynamoGenericQueryPartition, DynamoInsertPosition,
    DynamoObjectSnapshot, DynamoQuery, DynamoQueryIndex, DynamoQueryPartition, DynamoTransaction,
    DynamoTransactionOutcome, DynamoUtil, FailedCondition, GetOptions, IndexConfig, IndexKind,
    NumericOp, QueryAllOptions, TtlConfig, UpdateCondition,
};

// The context view, with the items `define_ctx_view!` generates next to it.
pub use crate::context::*;

// The schema: stored objects and the types of their fields.
// ----------------------------------------------------------------------------

pub use crate::schema::{
    AutoFields, Coordinate, DynamoFieldRename, DynamoMap, DynamoObject, DynamoObjectData,
    ForeignRef, IdLogic, MaterializedAttributes, MaybeCommittedDynamoObject, NestingLogic,
    PhantomObjectData, PkSk, Timestamp, True, AUTO_FIELDS_CREATED_AT, AUTO_FIELDS_SORT,
    AUTO_FIELDS_TTL, AUTO_FIELDS_UPDATED_AT, COLLAPSE_DATA_RESERVED_KEY,
    COLLAPSE_PLACEHOLDER_RESERVED_KEY, EXPAND_DATA_RESERVED_KEY,
};

// Conversion between a stored item and an object.
pub use crate::schema::item_deserialization::parse_dynamo_map;
pub use crate::schema::item_serialization::{
    build_dynamo_map_for_existing_obj, build_dynamo_map_for_new_obj, IdKeys,
};

// Extensions: object graphs, ingress and bundles.
// ----------------------------------------------------------------------------

pub use crate::ext::crud::{
    DynamoCrudAlgorithms, ManageChildBatch, ManageChildIndexedSingleton, ManageChildOrdered,
    ManageChildOrderedWithChildren, ManageChildSingleton, ManageChildUnordered,
    ManageChildUnorderedWithChildren, ManageRootIndexedSingleton, ManageRootSingleton,
    ManageRootUnordered, ManageRootUnorderedWithChildren, ParentOf,
};

pub use crate::ext::ingress::{
    CreateArgs, CreatePlan, OrderedCreate, OrderedCreateWithParent, PassFetchOrCreate,
    PassFetchOrCreateOrdered, PassFetchOrCreateOrderedWithParent, PassFetchOrCreateUnordered,
    PassFetchOrCreateUnorderedWithParent, PassOrFetch, PreparedIngress, RefFetchOrCreate,
    RefFetchOrCreateOrdered, RefFetchOrCreateOrderedWithParent, RefFetchOrCreateUnordered,
    RefFetchOrCreateUnorderedWithParent, RefOrFetch, UnorderedCreate, UnorderedCreateWithParent,
};

pub use crate::ext::bundling::{
    BundleDataPath, BundleId, BundleIdLogic, BundleNesting, Bundler, DynamoBundle,
    DynamoBundleItem, DynamoBundleObjectPolicy, DynamoBundlePolicy, DynamoBundleReferenceEncoding,
    DynamoBundleReferenceMatch, DynamoBundleReferenceRule, DynamoBundleStorage, DynamoImportResult,
    DynamoImportWarning, ImportMode,
};

// The seams a test or a caller swaps: the SDK backend and the overlay that
// makes reads consistent.
// ----------------------------------------------------------------------------

pub use crate::util::backend::{CtxHasDynamoBackend, DynamoBackend, MockDynamoBackend};
pub use crate::util::consistency_overlay::{
    CtxHasDynamoConsistencyOverlay, DynamoConsistencyOverlay, InMemoryDynamoConsistencyOverlay,
    OverlayMutation, DEFAULT_CONSISTENCY_OVERLAY_RETENTION,
};

// Errors.
// ----------------------------------------------------------------------------

pub use crate::errors::{
    DynamoBatchReadRetriesExhausted, DynamoBatchWriteRetriesExhausted, DynamoCalloutError,
    DynamoInvalidBatchOptimizedIdUsage, DynamoInvalidBundle, DynamoInvalidBundleValue,
    DynamoInvalidExtIdUsage, DynamoInvalidId, DynamoInvalidOperation, DynamoInvalidParent,
    DynamoInvalidPartitioning, DynamoInvalidPhantomObjectUsage, DynamoItemParsingError,
    DynamoNotFound, DynamoUnexpectedItemCount,
};

// Named by the expansion of `dynamo_object!`.
#[doc(hidden)]
pub use crate::schema::MaterializedAttributesResult;

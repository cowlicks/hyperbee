use std::{num::TryFromIntError, string::FromUtf8Error};
use thiserror::Error;

use hypercore::HypercoreError;
use prost::{DecodeError, EncodeError};

use crate::{
    blocks::BlocksBuilderError, hb::HyperbeeBuilderError, traverse::TraverseConfigBuilderError,
    tree::TreeBuilderError,
};

/// Error type used by all [`Result`]s in this library.
#[cfg_attr(feature = "ffi", derive(uniffi::Error), uniffi(flat_error))]
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum HyperbeeError {
    #[error("There was an error in the underlying Hypercore")]
    HypercoreError(#[from] HypercoreError),
    #[error("There was an error decoding Hypercore data")]
    DecodeError(#[from] DecodeError),
    #[error("No block at seq  `{0}`")]
    NoBlockAtSeqError(u64),
    #[error("There was an error building `crate::Hyperbee` from `crate::tree::Tree`")]
    TreeBuilderError(#[from] TreeBuilderError),
    #[error(
        "There was an error building `crate::blocks::Blocks` from `crate::blocks::BlocksBuilder`"
    )]
    BlocksBuilderError(#[from] BlocksBuilderError),
    #[error("There was an error building `crate::Hyperbee` from `crate::HyperbeeBuilder`")]
    HyperbeeBuilderError(#[from] HyperbeeBuilderError),
    #[error("Converting a u64 value [{0}] to usize failed. This is possibly a 32bit platform. Got error {1}")]
    U64ToUsizeConversionError(u64, TryFromIntError),
    #[error("Could not traverse child node. Got error: {0}")]
    GetChildInTraverseError(Box<dyn std::error::Error + Send + Sync>),
    #[error("There was an error building TraverseConfig")]
    TraverseConfigBuilderError(#[from] TraverseConfigBuilderError),
    #[error("There was an error building the iterator to traverse a node. Got error: {0}")]
    BuildIteratorInTraverseError(Box<dyn std::error::Error + Send + Sync>),
    #[error("There was an error encoding a messages::YoloIndex {0}")]
    YoloIndexEncodingError(EncodeError),
    #[error("There was an error encoding a messages::Header {0}")]
    HeaderEncodingError(EncodeError),
    #[error("There was an error encoding a messages::Node {0}")]
    NodeEncodingError(EncodeError),
    #[error("There was an error decoding a key")]
    KeyFromUtf8Error(#[from] FromUtf8Error),
    #[error("The tree has no root so this operation failed")]
    NoRootError,
    #[error("A checkout is read-only")]
    CheckoutIsReadOnly,
    #[error("A checkout never changes, so it cannot be watched")]
    CannotWatchCheckout,
    #[error("The block has no tree node at offset {offset}. If this is a checkout, its version may be inside a batch")]
    NoTreeNodeInBlock { offset: u64 },
    #[error("The tree already has a header")]
    HeaderAlreadyExists,
    #[error(
        "The core's length is {actual_length}, not {expected_length}: something else appended to it while changes were staged"
    )]
    CoreChangedWhileStaging {
        expected_length: u64,
        actual_length: u64,
    },
}

impl HyperbeeError {
    /// Whether a block was needed that is not stored locally, and was not waited for, as in a bee
    /// on [`Hypercore::with_get_offline`](hypercore::Hypercore::with_get_offline).
    pub fn is_block_not_stored(&self) -> bool {
        match self {
            Self::NoBlockAtSeqError(_) => true,
            Self::GetChildInTraverseError(source) | Self::BuildIteratorInTraverseError(source) => {
                source
                    .downcast_ref::<Self>()
                    .is_some_and(Self::is_block_not_stored)
            }
            _ => false,
        }
    }
}

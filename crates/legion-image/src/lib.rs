//! OCI images for Legion's Linux container runtime (`legion-crun`): references,
//! a registry client, and a node's store of images as OpenZFS layers; and for
//! building images (`legion local`), pushing and exporting them, and keeping them
//! without ZFS.

pub mod attest;
pub mod cosign;
pub mod fetch;
pub mod layer;
pub mod modes;
pub mod oci;
pub mod packages;
mod reference;
mod registry;
mod store;

pub use oci::{Config, ImageConfig};
pub use reference::{CLUSTER_REGISTRY, Reference, registry_of};
pub use registry::{
    Client, ClusterRegistryConfig, ClusterRegistryHandle, Credentials, RegistryHit, sha256,
};
pub use store::{GcRoots, Image, Pin, StorageMode, Store, StoreLock, chain_ids, hex_of};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("image reference {0}")]
    Reference(String),
    #[error("{0}")]
    Registry(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{what}: digest {got}, expected {expected}")]
    Digest {
        what: String,
        expected: String,
        got: String,
    },
    #[error("{0}")]
    Unsupported(String),
    /// No image for this node's platform: one for another may run on
    /// other nodes.
    #[error("{0}")]
    Platform(String),
    #[error("extracting a layer: {0}")]
    Extract(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Sys(#[from] legion_sys::Error),
}

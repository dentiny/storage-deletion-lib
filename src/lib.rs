//! Async file selection and deletion across OpenDAL storage backends.
//!
//! This crate currently provides the dependency foundation. Listing, glob
//! selection, dry-run manifests, and bounded parallel deletion will follow.
//!
//! Storage operations will use OpenDAL's async APIs. Local manifest I/O will
//! use `tokio::fs` and `tokio::io`.

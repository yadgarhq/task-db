//! `task-db` — the only writer of the task store (D4).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), identity and scope are enforced here, and the logic service
//! reaches this store only over gRPC — never by opening a connection of its own.

#![forbid(unsafe_code)]

pub mod boot;
mod idem;
mod read;
pub mod rotate;
mod rows;
pub mod schema;
pub mod service;
pub mod setting;
mod sql;
pub mod sweep;
mod tag_ids;
pub mod txn;
mod write;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        // `task.proto` imports `tag.proto` for `TagIdSet` (proto v23.0.0,
        // yaadgaar #1097), so prost emits this package and the task module's
        // generated code names it. This crate serves no tag RPC.
        pub mod tag {
            pub mod v1 {
                tonic::include_proto!("yadgar.tag.v1");
            }
        }
        pub mod task {
            pub mod v1 {
                tonic::include_proto!("yadgar.task.v1");
            }
        }
    }
}

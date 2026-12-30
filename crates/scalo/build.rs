// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 HYPERI PTY LIMITED
//
// Protobuf code generation for gRPC transport.
// Only runs when transport-grpc or transport-grpc-vector-compat features are enabled.

#[allow(
    clippy::unnecessary_wraps,
    reason = "it fails only with a gRPC feature on"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "transport-grpc")]
    let mut schema = wire_schema::Schema::default();

    // scalo native transport proto
    #[cfg(feature = "transport-grpc")]
    {
        let fds = prost_build::Config::new()
            .load_fds(&["proto/scalo/transport/v1/transport.proto"], &["proto"])?;
        schema.add(&fds);
        let mut config = prost_build::Config::new();
        config.enable_type_names();
        tonic_prost_build::configure()
            .build_server(true)
            .build_client(true)
            // Decode proto `bytes` fields ZERO-COPY into `bytes::Bytes` rather
            // than the default `Vec<u8>`. This is the serde-less property of the
            // native batch transport: `Record.payload` arrives as a refcounted
            // view, never copied or parsed. `"."` matches every bytes field in
            // the file (Record.payload, Header.value, PushRequest.payload). Per
            // prost-build docs, the zero-copy path only fires when the decode
            // source is itself a `bytes::Bytes`, which tonic's ProstCodec uses.
            .bytes(".")
            // Counts repeated entries before prost decodes, so a message of
            // empty records can't amplify into a large allocation.
            .codec_path("crate::transport::grpc::bounded::BoundedCodec")
            .compile_fds_with_config(fds, config)?;
    }

    // Vector wire protocol compat (vendored protos)
    #[cfg(feature = "transport-grpc-vector-compat")]
    {
        // Compile event.proto first (message types only, no services)
        prost_build::Config::new()
            .compile_protos(&["proto/vector/event.proto"], &["proto/vector"])?;

        // Compile vector.proto (service + request/response types)
        // extern_path tells prost the event types live in the sibling module
        let fds = prost_build::Config::new()
            .load_fds(&["proto/vector/vector.proto"], &["proto/vector"])?;
        schema.add(&fds);
        let mut config = prost_build::Config::new();
        config.enable_type_names();
        tonic_prost_build::configure()
            .build_server(true)
            .build_client(true)
            .codec_path("crate::transport::grpc::bounded::BoundedCodec")
            .extern_path(".event", "crate::transport::vector_compat::proto::event")
            .compile_fds_with_config(fds, config)?;
    }

    #[cfg(feature = "transport-grpc")]
    schema.write(&std::path::Path::new(&std::env::var("OUT_DIR")?).join("wire_schema.rs"))?;

    Ok(())
}

/// Writes `wire_schema.rs`, the table `src/sub/transport/grpc/bounded.rs` counts a
/// message's repeated entries from before prost decodes it.
#[cfg(feature = "transport-grpc")]
mod wire_schema {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;

    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{DescriptorProto, FileDescriptorSet};

    /// Every message in the descriptor sets, by package and its name within
    /// the package (`Log.FieldsEntry` for a nested one).
    #[derive(Default)]
    pub struct Schema {
        messages: BTreeMap<(String, String), DescriptorProto>,
    }

    impl Schema {
        pub fn add(&mut self, fds: &FileDescriptorSet) {
            for file in &fds.file {
                for message in &file.message_type {
                    self.add_message(file.package(), "", message);
                }
            }
        }

        fn add_message(&mut self, package: &str, scope: &str, message: &DescriptorProto) {
            let name = if scope.is_empty() {
                message.name().to_string()
            } else {
                format!("{scope}.{}", message.name())
            };
            for nested in &message.nested_type {
                self.add_message(package, &name, nested);
            }
            self.messages
                .entry((package.to_string(), name))
                .or_insert_with(|| message.clone());
        }

        /// The index of the message a field's `.package.Name` type names.
        fn index(&self, type_name: &str) -> Option<usize> {
            let type_name = type_name.trim_start_matches('.');
            self.messages.keys().position(|(package, name)| {
                let local = if package.is_empty() {
                    Some(type_name)
                } else {
                    type_name
                        .strip_prefix(package.as_str())
                        .and_then(|rest| rest.strip_prefix('.'))
                };
                local == Some(name.as_str())
            })
        }

        /// For each message, the fields prost decodes into a `Vec` or map
        /// entry (counted) or into a nested message (walked).
        pub fn write(&self, path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
            let mut out = String::from(
                "/// Per message, `(field number, 1 for a list, nested message)` sorted by number.\n\
                 pub(crate) static MESSAGES: &[&[(u32, usize, Option<usize>)]] = &[\n",
            );
            for ((package, name), message) in &self.messages {
                let mut fields = Vec::new();
                for field in &message.field {
                    let nested = if field.r#type() == Type::Message {
                        let index = self.index(field.type_name()).ok_or_else(|| {
                            format!("{package}.{name}: no message {}", field.type_name())
                        })?;
                        Some(index)
                    } else {
                        None
                    };
                    let counted = field.label() == Label::Repeated
                        && matches!(field.r#type(), Type::Message | Type::String | Type::Bytes);
                    if counted || nested.is_some() {
                        fields.push((field.number(), usize::from(counted), nested));
                    }
                }
                fields.sort_unstable();
                writeln!(out, "    &{fields:?},")?;
            }
            out.push_str(
                "];\n\n/// The `MESSAGES` index of a message, by package and name.\n\
                 pub(crate) fn message_index(package: &str, name: &str) -> Option<usize> {\n    \
                 match (package, name) {\n",
            );
            for (index, (package, name)) in self.messages.keys().enumerate() {
                writeln!(out, "        ({package:?}, {name:?}) => Some({index}),")?;
            }
            out.push_str("        _ => None,\n    }\n}\n");
            std::fs::write(path, out)?;
            Ok(())
        }
    }
}

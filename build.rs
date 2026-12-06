extern crate prost_build;

fn main() {
    prost_build::Config::new()
        // `schema.proto` matches JS Hyperbee's exactly. Its `Extension` messages belong to the
        // `hyperbee` protocol extension, which is not implemented yet (see the extension item in
        // the cross-repo TODO.md), so nothing constructs them.
        .type_attribute(".Extension", "#[allow(dead_code)]")
        .compile_protos(&["src/schema.proto"], &["src/"])
        .expect("schema.proto must exist");
}

//! `src/messages.rs` is generated from `src/schema.proto` and committed, so that building hyperbee
//! does not need `protoc`. This checks that the two match, or with `REGENERATE_MESSAGES=1`
//! regenerates it. Needs `protoc`.

use std::{env, fs, path::Path};

const HEADER: &str = "\
// DO NOT EDIT. Generated from schema.proto. To change it, edit schema.proto and run:
//
//     REGENERATE_MESSAGES=1 cargo test --test generated_messages
//
";

#[test]
fn messages_match_the_schema() {
    let source_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let output_dir = tempfile::tempdir().unwrap();
    prost_build::Config::new()
        .out_dir(output_dir.path())
        // `schema.proto` matches JS Hyperbee's exactly. Its `Extension` messages belong to the
        // `hyperbee` protocol extension, which is not implemented yet (see the extension item in
        // the cross-repo TODO.md), so nothing constructs them.
        .type_attribute(".Extension", "#[allow(dead_code)]")
        .compile_protos(&[source_dir.join("schema.proto")], &[&source_dir])
        .expect("could not compile schema.proto");
    // prost-build names the file after the schema's package, and ours has none.
    let generated = fs::read_to_string(output_dir.path().join("_.rs")).unwrap();
    let expected = format!("{HEADER}{generated}");

    let messages_path = source_dir.join("messages.rs");
    if env::var_os("REGENERATE_MESSAGES").is_some_and(|value| value == "1") {
        fs::write(&messages_path, expected).unwrap();
        return;
    }
    let committed = fs::read_to_string(&messages_path).unwrap();
    assert!(
        committed == expected,
        "src/messages.rs does not match src/schema.proto. Do not edit it by hand. Regenerate it \
         with: REGENERATE_MESSAGES=1 cargo test --test generated_messages"
    );
}

use std::time::Duration;

use hypercore::{
    hypercore_handshake::{
        state_machine::{hc_specific::generate_keypair, SecStream},
        Cipher, CipherTrait,
    },
    Hypercore, HypercoreBuilder, Storage,
};
use tokio_util::compat::TokioAsyncReadCompatExt;
use uint24le_framing::Uint24LELengthPrefixedFraming;

use crate::Hyperbee;

/// Create a pair of connected in-memory encrypted streams.
fn create_connected_streams() -> (impl CipherTrait + 'static, impl CipherTrait + 'static) {
    let (a_b, b_a) = tokio::io::duplex(64 * 1024);
    let a_b = Uint24LELengthPrefixedFraming::new(a_b.compat());
    let b_a = Uint24LELengthPrefixedFraming::new(b_a.compat());
    let keypair = generate_keypair().unwrap();
    let initiator = Cipher::new(
        Some(Box::new(a_b)),
        SecStream::new_initiator_xx(&[]).unwrap().into(),
    );
    let responder = Cipher::new(
        Some(Box::new(b_a)),
        SecStream::new_responder_xx(&keypair, &[]).unwrap().into(),
    );
    (initiator, responder)
}

/// Create a writer [`Hypercore`] and a blank reader with the same key.
async fn writer_and_reader_cores() -> Result<(Hypercore, Hypercore), Box<dyn std::error::Error>> {
    let writer = HypercoreBuilder::new(Storage::new_memory().await?)
        .build()
        .await?;
    let reader = HypercoreBuilder::new(Storage::new_memory().await?)
        .key(writer.key())
        .build()
        .await?;
    Ok((writer, reader))
}

const MAX_LOOPS: usize = 25;

macro_rules! assert_gets {
    ($core:expr, $key:expr, $val:expr) => {
        let mut n_loops = 0;
        loop {
            if n_loops > MAX_LOOPS {
                panic!(
                    "Hb::get for key {} took too long",
                    String::from_utf8_lossy($key)
                );
            }
            if let Ok(Some((_, Some(x)))) = $core.get($key).await {
                assert_eq!(x, $val);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            n_loops += 1;
        }
    };
}

#[tokio::test]
async fn hello_world() -> Result<(), Box<dyn std::error::Error>> {
    let (writer_core, reader_core) = writer_and_reader_cores().await?;
    let (a_to_b, b_to_a) = create_connected_streams();
    let writer_bee = Hyperbee::from_hypercore(writer_core)?;
    let reader_bee = Hyperbee::from_hypercore(reader_core)?;
    // Spawned only because this test has no loop of its own to poll the replicators from.
    let _writer_replicator = tokio::spawn(writer_bee.core().replicate(a_to_b));
    let _reader_replicator = tokio::spawn(reader_bee.core().replicate(b_to_a));

    writer_bee.put(b"hello", Some(b"world")).await?;
    assert_gets!(reader_bee, b"hello", b"world");

    // A change that fails, here as the reader cannot sign it, leaves nothing behind in the cache.
    assert!(reader_bee.put(b"hello", Some(b"mine")).await.is_err());
    assert!(reader_bee.put(b"key", Some(b"mine")).await.is_err());
    assert!(reader_bee.del(b"hello").await.is_err());
    assert_gets!(reader_bee, b"hello", b"world");
    assert_eq!(reader_bee.get(b"key").await?, None);
    Ok(())
}

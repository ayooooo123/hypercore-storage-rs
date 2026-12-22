//! `fixtures/manifests.txt` holds manifests encoded by npm hypercore 11.40.3,
//! one hex string per line.

use compact_encoding::{decode, encode};
use hypercore_storage::Manifest;

fn fixtures() -> Vec<Vec<u8>> {
    include_str!("fixtures/manifests.txt")
        .lines()
        .map(|line| {
            (0..line.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&line[i..i + 2], 16).unwrap())
                .collect()
        })
        .collect()
}

#[test]
fn manifests_match_js() {
    let mut shapes = Vec::new();
    for bytes in fixtures() {
        let manifest: Manifest = decode(bytes.clone()).unwrap();
        shapes.push((manifest.version, manifest.quorum, manifest.signers.len()));
        assert_eq!(encode(&manifest), bytes);
    }
    // Version, quorum and signer count of each case, as JS decodes them.
    assert_eq!(
        shapes,
        [
            (0, 1, 1),
            (0, 0, 0),
            (0, 2, 3),
            (1, 1, 1),
            (1, 2, 2),
            (2, 0, 0),
            (3, 1, 1)
        ]
    );
}

#[test]
fn truncated_manifests_are_errors() {
    for bytes in fixtures() {
        for cut in 0..bytes.len() {
            assert!(decode::<Manifest>(bytes[..cut].to_vec()).is_err());
        }
    }
}

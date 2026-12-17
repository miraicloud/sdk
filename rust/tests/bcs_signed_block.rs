use bytes::Bytes;
use miraicloud::sui::stream::{
    BlockRef, BlockTransactionVotes, BlockVersion, CommitVote, ConsensusTransactionKind,
    MisbehaviorProof, MisbehaviorReport, SignedBlock, StreamError, compute_block_digest,
};

fn push_uleb128(out: &mut Vec<u8>, mut val: u32) {
    while val >= 0x80 {
        out.push((val as u8) | 0x80);
        val >>= 7;
    }
    out.push(val as u8);
}

fn push_block_ref(out: &mut Vec<u8>, r: &BlockRef) {
    out.extend_from_slice(&r.round.to_le_bytes());
    out.extend_from_slice(&r.author.to_le_bytes());
    out.extend_from_slice(&r.digest);
}

#[allow(clippy::too_many_arguments)]
fn encode_signed_block_bcs(
    version: BlockVersion,
    epoch: u64,
    round: u32,
    author: u32,
    timestamp_ms: u64,
    ancestors: &[BlockRef],
    transactions: &[Vec<u8>],
    transaction_votes: &[BlockTransactionVotes],
    cutoff_round: u32,
    commit_votes: &[CommitVote],
    misbehavior_reports: &[MisbehaviorReport],
    signature: &[u8],
) -> Vec<u8> {
    let mut out = Vec::new();
    let variant = match version {
        BlockVersion::V1 => 0u32,
        BlockVersion::V2 => 1u32,
        BlockVersion::V3 => 2u32,
    };
    push_uleb128(&mut out, variant);
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&round.to_le_bytes());
    out.extend_from_slice(&author.to_le_bytes());
    out.extend_from_slice(&timestamp_ms.to_le_bytes());

    push_uleb128(&mut out, ancestors.len() as u32);
    for a in ancestors {
        push_block_ref(&mut out, a);
    }

    push_uleb128(&mut out, transactions.len() as u32);
    for tx in transactions {
        push_uleb128(&mut out, tx.len() as u32);
        out.extend_from_slice(tx);
    }

    match version {
        BlockVersion::V1 => {}
        BlockVersion::V2 => {
            push_uleb128(&mut out, transaction_votes.len() as u32);
            for tv in transaction_votes {
                push_block_ref(&mut out, &tv.block_ref);
                push_uleb128(&mut out, tv.rejects.len() as u32);
                for r in &tv.rejects {
                    out.extend_from_slice(&r.to_le_bytes());
                }
            }
        }
        BlockVersion::V3 => {
            push_uleb128(&mut out, transaction_votes.len() as u32);
            for tv in transaction_votes {
                push_block_ref(&mut out, &tv.block_ref);
                push_uleb128(&mut out, tv.rejects.len() as u32);
                for r in &tv.rejects {
                    out.extend_from_slice(&r.to_le_bytes());
                }
            }
            out.extend_from_slice(&cutoff_round.to_le_bytes());
        }
    }

    push_uleb128(&mut out, commit_votes.len() as u32);
    for cv in commit_votes {
        out.extend_from_slice(&cv.index.to_le_bytes());
        out.extend_from_slice(&cv.digest);
    }

    push_uleb128(&mut out, misbehavior_reports.len() as u32);
    for mr in misbehavior_reports {
        out.extend_from_slice(&mr.target.to_le_bytes());
        match mr.proof {
            MisbehaviorProof::InvalidBlock(bref) => {
                push_uleb128(&mut out, 0);
                push_block_ref(&mut out, &bref);
            }
        }
    }

    push_uleb128(&mut out, signature.len() as u32);
    out.extend_from_slice(signature);
    out
}

fn make_consensus_tx(tracking_id: [u8; 8], kind_variant: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 5 + payload.len());
    out.extend_from_slice(&tracking_id);
    push_uleb128(&mut out, kind_variant);
    out.extend_from_slice(payload);
    out
}

#[test]
fn decode_signed_block_v1_v2_v3_full_multi_ancestor_and_multi_tx() {
    // 140 ancestors forces multi-byte ULEB128 length encoding (>127).
    let ancestors: Vec<BlockRef> = (0..140u32)
        .map(|i| BlockRef {
            round: 999 - (i % 3),
            author: i,
            digest: [(i as u8).wrapping_mul(3).wrapping_add(1); 32],
        })
        .collect();

    let transactions = vec![
        make_consensus_tx([1, 2, 3, 4, 5, 6, 7, 8], 12, b"user-tx-v2-body"),
        make_consensus_tx([9, 8, 7, 6, 5, 4, 3, 2], 11, b"ckpt-sig-v2"),
        make_consensus_tx([0xaa; 8], 9, b"user-tx-v1"),
        make_consensus_tx([0xbb; 8], 13, b"deny-config"),
        make_consensus_tx([0xcc; 8], 99, b"future-variant-payload"),
        b"short".to_vec(),
    ];

    let tx_votes = vec![
        BlockTransactionVotes {
            block_ref: ancestors[0],
            rejects: vec![0, 3, 17],
        },
        BlockTransactionVotes {
            block_ref: ancestors[1],
            rejects: vec![],
        },
    ];

    let commit_votes = vec![
        CommitVote {
            index: 500_001,
            digest: [0x55; 32],
        },
        CommitVote {
            index: 500_002,
            digest: [0x66; 32],
        },
    ];

    let misbehavior_reports = vec![MisbehaviorReport {
        target: 42,
        proof: MisbehaviorProof::InvalidBlock(ancestors[2]),
    }];

    let signature = [0xdeu8; 64];

    for version in [BlockVersion::V1, BlockVersion::V2, BlockVersion::V3] {
        let bcs_bytes = encode_signed_block_bcs(
            version,
            1337,
            1000,
            7,
            1_750_000_123_456,
            &ancestors,
            &transactions,
            &tx_votes,
            980,
            &commit_votes,
            &misbehavior_reports,
            &signature,
        );

        let expected_digest = compute_block_digest(&bcs_bytes);
        let decoded = SignedBlock::decode_bcs(Bytes::from(bcs_bytes.clone())).unwrap();

        assert_eq!(decoded.version, version);
        assert_eq!(decoded.epoch, 1337);
        assert_eq!(decoded.round, 1000);
        assert_eq!(decoded.author, 7);
        assert_eq!(decoded.timestamp_ms, 1_750_000_123_456);
        assert_eq!(decoded.ancestors, ancestors);
        assert_eq!(decoded.transactions.len(), 6);

        // Verify parsed ConsensusTransaction kinds and raw payloads.
        assert_eq!(
            decoded.transactions[0].tracking_id,
            Some([1, 2, 3, 4, 5, 6, 7, 8])
        );
        assert_eq!(
            decoded.transactions[0].kind,
            ConsensusTransactionKind::UserTransactionV2
        );
        assert!(decoded.transactions[0].is_user_transaction());
        assert_eq!(
            decoded.transactions[0].payload_bytes(),
            Some(&b"user-tx-v2-body"[..])
        );
        assert_eq!(decoded.transactions[0].data.as_ref(), &transactions[0][..]);

        assert_eq!(
            decoded.transactions[1].kind,
            ConsensusTransactionKind::CheckpointSignatureV2
        );
        assert!(!decoded.transactions[1].is_user_transaction());

        assert_eq!(
            decoded.transactions[2].kind,
            ConsensusTransactionKind::UserTransaction
        );
        assert!(decoded.transactions[2].is_user_transaction());

        assert_eq!(
            decoded.transactions[3].kind,
            ConsensusTransactionKind::UpdateTransactionDenyConfig
        );

        assert_eq!(
            decoded.transactions[4].kind,
            ConsensusTransactionKind::Unknown(Some(99))
        );
        assert_eq!(
            decoded.transactions[4].payload_bytes(),
            Some(&b"future-variant-payload"[..])
        );

        assert_eq!(decoded.transactions[5].tracking_id, None);
        assert_eq!(
            decoded.transactions[5].kind,
            ConsensusTransactionKind::Unknown(None)
        );
        assert_eq!(decoded.transactions[5].data.as_ref(), b"short");

        match version {
            BlockVersion::V1 => {
                assert!(decoded.transaction_votes.is_empty());
                assert_eq!(decoded.transaction_votes_cutoff_round, None);
            }
            BlockVersion::V2 => {
                assert_eq!(decoded.transaction_votes, tx_votes);
                assert_eq!(decoded.transaction_votes_cutoff_round, None);
            }
            BlockVersion::V3 => {
                assert_eq!(decoded.transaction_votes, tx_votes);
                assert_eq!(decoded.transaction_votes_cutoff_round, Some(980));
            }
        }

        assert_eq!(decoded.commit_votes, commit_votes);
        assert_eq!(decoded.misbehavior_reports, misbehavior_reports);
        assert_eq!(decoded.signature.as_ref(), &signature);
        assert_eq!(decoded.raw_bcs.as_ref(), &bcs_bytes[..]);
        assert_eq!(decoded.compute_digest(), expected_digest);
        assert_eq!(
            decoded.block_ref(),
            BlockRef {
                round: 1000,
                author: 7,
                digest: expected_digest,
            }
        );
    }
}

#[test]
fn compute_digest_matches_unkeyed_blake2b256_and_covers_signature() {
    let empty_digest = compute_block_digest(b"");
    let expected_rfc7693: [u8; 32] = [
        0x0e, 0x57, 0x51, 0xc0, 0x26, 0xe5, 0x43, 0xb2, 0xe8, 0xab, 0x2e, 0xb0, 0x60, 0x99, 0xda,
        0xa1, 0xd1, 0xe5, 0xdf, 0x47, 0x77, 0x8f, 0x77, 0x87, 0xfa, 0xab, 0x45, 0xcd, 0xf1, 0x2f,
        0xe3, 0xa8,
    ];
    assert_eq!(empty_digest, expected_rfc7693);

    let b1 = encode_signed_block_bcs(
        BlockVersion::V2,
        10,
        5,
        1,
        1000,
        &[],
        &[],
        &[],
        0,
        &[],
        &[],
        &[0x01; 64],
    );
    let b2 = encode_signed_block_bcs(
        BlockVersion::V2,
        10,
        5,
        1,
        1000,
        &[],
        &[],
        &[],
        0,
        &[],
        &[],
        &[0x02; 64],
    );
    assert_ne!(compute_block_digest(&b1), compute_block_digest(&b2));
}

#[test]
fn bcs_rejects_malformed_truncated_trailing_and_non_canonical_inputs() {
    // Empty
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::new()),
        Err(StreamError::BcsDecode(_))
    ));

    // Unknown Block variant 3
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::from_static(&[3, 0, 0, 0])),
        Err(StreamError::BcsDecode(_))
    ));

    // Non-canonical ULEB128 (0x80, 0x00)
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::from_static(&[0x80, 0x00])),
        Err(StreamError::BcsDecode(_))
    ));

    // Valid V3 with extra trailing byte must fail
    let mut valid_v3 = encode_signed_block_bcs(
        BlockVersion::V3,
        5,
        10,
        2,
        9999,
        &[],
        &[],
        &[],
        4,
        &[],
        &[],
        &[0xaa; 64],
    );
    valid_v3.push(0x00);
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::from(valid_v3.clone())),
        Err(StreamError::BcsDecode(_))
    ));

    // Truncated signature must fail
    valid_v3.truncate(valid_v3.len() - 5);
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::from(valid_v3)),
        Err(StreamError::BcsDecode(_))
    ));

    // Absurd ancestor count must fail cleanly without OOM
    let mut oom_probe = vec![1u8]; // V2
    oom_probe.extend_from_slice(&1u64.to_le_bytes());
    oom_probe.extend_from_slice(&2u32.to_le_bytes());
    oom_probe.extend_from_slice(&3u32.to_le_bytes());
    oom_probe.extend_from_slice(&4u64.to_le_bytes());
    push_uleb128(&mut oom_probe, u32::MAX);
    assert!(matches!(
        SignedBlock::decode_bcs(Bytes::from(oom_probe)),
        Err(StreamError::BcsDecode(_))
    ));
}

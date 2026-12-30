//! Writes the seed corpora of the fuzz targets, from the formats themselves.
//!
//! ```bash
//! cd server/fuzz
//! cargo run --bin seeds -- corpus
//! ```
//!
//! Each target's directory gets a handful of small files: valid inputs of every
//! shape the parser knows, and a few that are nearly valid, which is where a
//! parser goes wrong. They are what a run starts from; a run grows its own
//! corpus beside them and does not commit it.

use std::fs;
use std::path::Path;

use hashtally::{CatalogStore, Manifest};
use hashtally_server::archive::checkpoints::{
    Description, FileRef, ManifestRef, Position, point_key,
};
use hashtally_server::ops::BatchBuilder;

fn put(dir: &Path, target: &str, name: &str, bytes: impl AsRef<[u8]>) {
    let dir = dir.join(target);
    fs::create_dir_all(&dir).expect("a directory");
    fs::write(dir.join(name), bytes).expect("a file");
}

/// Bytes of a frame of `kind`: the header the peer port reads, and the body.
fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![kind, 0, 0, 0];
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    out
}

fn hello(kind: u8, protocol: u16, node: u64, role: u8) -> Vec<u8> {
    let mut body = protocol.to_le_bytes().to_vec();
    body.extend_from_slice(&node.to_le_bytes());
    body.push(role);
    frame(kind, &body)
}

fn log_id(out: &mut Vec<u8>, id: Option<(u64, u64, u64)>) {
    match id {
        None => out.push(0),
        Some((term, node, index)) => {
            out.push(1);
            for word in [term, node, index] {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
    }
}

fn vote(out: &mut Vec<u8>, term: u64, node: u64, committed: bool) {
    out.extend_from_slice(&term.to_le_bytes());
    out.extend_from_slice(&node.to_le_bytes());
    out.push(u8::from(committed));
}

fn entry(out: &mut Vec<u8>, index: u64, tag: u8, payload: &[u8]) {
    for word in [index, 1, 1] {
        out.extend_from_slice(&word.to_le_bytes());
    }
    out.push(tag);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
}

fn key(k: u8) -> [u8; 16] {
    let mut key = [0; 16];
    key[6] = 0x40;
    key[8] = 0x80;
    key[15] = k;
    key
}

fn rows(n: u32, shift: u32) -> Vec<(u32, u32)> {
    (0..n)
        .map(|i| ((i * 7 + shift) % 97, 100 + i * 5))
        .collect()
}

fn main() {
    let Some(out) = std::env::args().nth(1) else {
        eprintln!("usage: seeds DIR");
        std::process::exit(2);
    };
    let out = Path::new(&out);

    // The body of a batch.
    let mut one = BatchBuilder::new();
    one.upsert(&key(1), 7, rows(3, 0));
    let one = one.finish();
    let mut many = BatchBuilder::new();
    many.upsert(&key(1), 7, rows(5, 0))
        .remove(&key(2), 9)
        .upsert(&key(3), 1, rows(2, 4));
    let many = many.finish();
    let mut removal = BatchBuilder::new();
    removal.remove(&key(4), 12);
    let removal = removal.finish();
    put(out, "batch", "one-upsert", &one);
    put(out, "batch", "three-operations", &many);
    put(out, "batch", "one-removal", &removal);
    put(out, "batch", "cut-short", &many[..many.len() - 5]);
    put(
        out,
        "batch",
        "unknown-tag",
        [&[9u8][..], &many[1..]].concat(),
    );
    let mut huge = one.clone();
    huge[25..29].copy_from_slice(&u32::MAX.to_le_bytes());
    put(out, "batch", "row-count-lies", &huge);
    put(out, "batch", "empty", b"");

    // A write: key, version, body; and the query of a removal.
    let body: Vec<u8> = rows(4, 1)
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect();
    let uuid = "00000000-0000-4000-8000-000000000001";
    put(
        out,
        "write",
        "put",
        [format!("{uuid}\n7\n").as_bytes(), &body].concat(),
    );
    put(
        out,
        "write",
        "delete",
        format!("{uuid}\nversion=9\n").as_bytes(),
    );
    put(
        out,
        "write",
        "no-version",
        [format!("{uuid}\n\n").as_bytes(), &body].concat(),
    );
    put(
        out,
        "write",
        "bad-key",
        [b"not-a-uuid\n7\n".as_slice(), &body].concat(),
    );
    put(
        out,
        "write",
        "odd-body",
        [
            format!("{uuid}\n18446744073709551615\n").as_bytes(),
            &body[..13],
        ]
        .concat(),
    );

    // A search: query, deadline, position, body.
    put(
        out,
        "search",
        "default",
        [b"\n\n\n".as_slice(), &body].concat(),
    );
    put(
        out,
        "search",
        "loose",
        [
            b"preset=loose&fanout=3&near_bins=2&second_peak=true\n250\n0\n".as_slice(),
            &body,
        ]
        .concat(),
    );
    put(out, "search", "floors", [b"min_total_votes=4&min_best_votes=2&offset_tolerance=1&min_noise_bins=3&max_times=2\n\n\n".as_slice(), &body].concat());
    put(out, "search", "huge-numbers", [b"min_total_votes=4294967295&fanout=18446744073709551615&offset_tolerance=4294967295&near_bins=4294967295&max_times=18446744073709551615\n\n\n".as_slice(), &body].concat());
    put(
        out,
        "search",
        "unknown",
        b"preset=nope&x=1\nsoon\n-1\n".as_slice(),
    );
    put(
        out,
        "search",
        "odd-rows",
        [b"\n\n7\n".as_slice(), &body[..21]].concat(),
    );

    // The peer port.
    for (name, bytes) in [
        ("hello", hello(1, 1, 2, 1)),
        ("hello-reply", hello(0x81, 1, 3, 4)),
        ("hello-far-version", hello(1, 9, 2, 2)),
        ("hello-bad-role", hello(1, 1, 2, 9)),
        ("hello-short", frame(1, &[1, 0, 2])),
    ] {
        put(out, "peer_hello", name, &bytes);
    }
    let mut heartbeat = Vec::new();
    vote(&mut heartbeat, 3, 1, true);
    log_id(&mut heartbeat, Some((3, 1, 40)));
    log_id(&mut heartbeat, Some((3, 1, 41)));
    heartbeat.extend_from_slice(&0u32.to_le_bytes());
    let mut appending = Vec::new();
    vote(&mut appending, 3, 1, true);
    log_id(&mut appending, Some((3, 1, 40)));
    log_id(&mut appending, None);
    appending.extend_from_slice(&3u32.to_le_bytes());
    entry(&mut appending, 41, 3, b"");
    let mut upsert = BatchBuilder::new();
    upsert.upsert(&key(5), 2, rows(4, 2));
    entry(&mut appending, 42, 1, &upsert.finish()[1..]);
    entry(
        &mut appending,
        43,
        4,
        br#"{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:7000"},"2":{"addr":"b:7000"},"3":{"addr":"c:7000"}}}"#,
    );
    // The finalize entry of release 2: a group is finalized at release 2.
    let mut finalizing = Vec::new();
    vote(&mut finalizing, 3, 1, true);
    log_id(&mut finalizing, Some((3, 1, 40)));
    log_id(&mut finalizing, None);
    finalizing.extend_from_slice(&1u32.to_le_bytes());
    entry(&mut finalizing, 41, 5, &2u16.to_le_bytes());
    let mut forward = 77u64.to_le_bytes().to_vec();
    forward.extend_from_slice(&many);
    let mut answer = 77u64.to_le_bytes().to_vec();
    answer.push(0);
    answer.extend_from_slice(&2u32.to_le_bytes());
    for (status, lsn) in [(1u8, 90u64), (4, 91)] {
        answer.push(status);
        answer.extend_from_slice(&lsn.to_le_bytes());
    }
    let mut refused = 78u64.to_le_bytes().to_vec();
    refused.push(1);
    refused.push(1);
    refused.extend_from_slice(&2u64.to_le_bytes());
    let mut failed = 79u64.to_le_bytes().to_vec();
    failed.push(5);
    failed.push(1);
    failed.extend_from_slice(b"too many rows");
    let mut conflict = vec![1];
    log_id(&mut conflict, Some((3, 1, 40)));
    conflict.push(1);
    conflict.extend_from_slice(&1u32.to_le_bytes());
    log_id(&mut conflict, Some((2, 1, 39)));
    let mut matched = vec![0];
    log_id(&mut matched, Some((3, 1, 43)));
    let mut higher = vec![2];
    vote(&mut higher, 5, 2, false);
    let mut offer = Vec::new();
    let meta = br#"{"last_log_id":{"leader_id":{"term":3,"node_id":1},"index":40},"last_membership":{"log_id":null,"membership":{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:7000"},"2":{"addr":"b:7000"},"3":{"addr":"c:7000"}}}},"snapshot_id":"3-1-40-1"}"#;
    offer.extend_from_slice(&(meta.len() as u32).to_le_bytes());
    offer.extend_from_slice(meta);
    offer.extend_from_slice(&4u32.to_le_bytes());
    offer.extend_from_slice(b"MANI");
    offer.extend_from_slice(&1u32.to_le_bytes());
    let name = b"seg-00000001.afs";
    offer.push(name.len() as u8);
    offer.extend_from_slice(name);
    offer.extend_from_slice(&100u64.to_le_bytes());
    offer.push(4);
    offer.extend_from_slice(b"tail");
    let vote_request = br#"{"vote":{"leader_id":{"term":4,"node_id":2},"committed":false},"last_log_id":{"leader_id":{"term":3,"node_id":1},"index":43}}"#;
    for (name, bytes) in [
        ("heartbeat", frame(2, &heartbeat)),
        ("append", frame(2, &appending)),
        ("append-finalize", frame(2, &finalizing)),
        ("append-ok", frame(0x82, &matched)),
        ("append-conflict", frame(0x82, &conflict)),
        ("append-higher-vote", frame(0x82, &higher)),
        ("forward", frame(9, &forward)),
        ("forward-ok", frame(0x89, &answer)),
        ("forward-not-leader", frame(0x89, &refused)),
        ("forward-refused", frame(0x89, &failed)),
        ("vote", frame(3, vote_request)),
        ("pre-vote", frame(4, vote_request)),
        ("offer", frame(6, &offer)),
        ("hello", hello(1, 1, 2, 4)),
        (
            "two-frames",
            [hello(1, 1, 2, 2), frame(2, &heartbeat)].concat(),
        ),
        ("length-lies", {
            let mut f = frame(2, &heartbeat);
            f[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
            f
        }),
    ] {
        put(out, "peer_frames", name, &bytes);
    }

    // What S3 answers.
    put(
        out,
        "s3_xml",
        "listing",
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>prod/</Prefix><KeyCount>2</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken><Contents><Key>prod/checkpoints/points/00000000000000000003-00000000000000000001-00000000000000000040</Key><LastModified>2013-05-24T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag><Size>12</Size><StorageClass>STANDARD</StorageClass></Contents><Contents><Key>prod/a&amp;b</Key><LastModified>2013-05-25T00:00:00.000Z</LastModified><Size>0</Size></Contents><Contents><Key>other/x</Key><LastModified>2013-05-25T00:00:00.000Z</Key><Size>5</Size></Contents></ListBucketResult>"#,
    );
    put(
        out,
        "s3_xml",
        "error",
        "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>4442587FB7D0A2F9</RequestId></Error>",
    );
    put(
        out,
        "s3_xml",
        "upload",
        r#"<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>VXBsb2FkIElE&#x41;</UploadId></InitiateMultipartUploadResult>"#,
    );
    put(
        out,
        "s3_xml",
        "dates",
        "2026-12-12T16:27:30.000Z\nSun, 06 Nov 1994 08:49:37 GMT",
    );
    put(
        out,
        "s3_xml",
        "entities",
        "<Error><Code>&#1114112;&amp;&lt;&#x;&#;&</Code><Message>&#xD800;</Message></Error>",
    );
    put(
        out,
        "s3_xml",
        "unclosed",
        "<Contents><Key>a</Key><Size>1</Size><Contents><Key>",
    );
    // Found by the target's reading of a long text of ampersands: each looked for
    // its semicolon to the end of the text, so a page of them took time as
    // the square of its length. A few thousand of them are quick either way: the
    // regression test, with sixteen mebibytes, is in archive/s3/xml.rs.
    put(
        out,
        "s3_xml",
        "ampersands",
        &format!("<Error><Code>{}</Code></Error>", "&".repeat(4096)),
    );

    // An archived checkpoint: a real store, its manifest, and the description
    // an upload of it writes.
    let work = out.join(".work");
    let _ = fs::remove_dir_all(&work);
    let mut store = CatalogStore::create(&work).expect("a store");
    for k in 0..3 {
        store
            .upsert(key(k), 1, rows(20, u32::from(k)))
            .expect("an upsert");
    }
    // The metadata of a checkpoint at log position 3/1/40, as the server writes it.
    let mut metadata = b"HTCP".to_vec();
    metadata.extend_from_slice(&1u16.to_le_bytes());
    metadata.extend_from_slice(&[0, 0]);
    for word in [3u64, 1, 40] {
        metadata.extend_from_slice(&word.to_le_bytes());
    }
    store.set_metadata(metadata.clone());
    store.save().expect("a save");
    drop(store);
    let manifest_bytes = fs::read(work.join(Manifest::FILE_NAME)).expect("a manifest");
    let manifest = Manifest::from_bytes(&manifest_bytes).expect("it reads");
    let position = Position {
        term: 3,
        node: 1,
        index: 40,
    };
    let files: Vec<FileRef> = manifest
        .entries()
        .iter()
        .map(|entry| FileRef {
            name: entry.file_name(),
            key: format!("checkpoints/files/{}", entry.file_name()),
            bytes: entry.bytes(),
        })
        .collect();
    let description = Description {
        format: 1,
        position,
        group: false,
        membership: None,
        taken_ms: 1_765_350_000_000,
        archived_ms: 1_765_350_060_000,
        node: Some(1),
        store_id: manifest.store_id().map(|id| format!("{id:032x}")),
        generation: manifest.generation(),
        references: manifest.reference_count() as u64,
        live_references: manifest.live_count() as u64,
        segments: manifest.entries().len() as u64,
        postings: manifest.posting_count(),
        manifest: ManifestRef {
            key: "checkpoints/manifests/abc".into(),
            bytes: manifest_bytes.len() as u64,
            sha256: "0".repeat(64),
        },
        files,
    };
    let json = serde_json::to_vec_pretty(&description).expect("JSON");
    put(
        out,
        "checkpoint",
        "described",
        [json.as_slice(), &[0], &manifest_bytes].concat(),
    );
    let mut grouped = description.clone();
    grouped.group = true;
    grouped.membership = Some(
        serde_json::json!({"log_id": null, "membership": {"configs": [[1, 2, 3]], "nodes": {}}}),
    );
    put(
        out,
        "checkpoint",
        "grouped",
        [
            serde_json::to_vec(&grouped).expect("JSON").as_slice(),
            &[0],
            &manifest_bytes,
        ]
        .concat(),
    );
    let mut huge = description.clone();
    huge.files[0].bytes = u64::MAX;
    huge.manifest.bytes = u64::MAX;
    put(
        out,
        "checkpoint",
        "sizes-overflow",
        [
            serde_json::to_vec(&huge).expect("JSON").as_slice(),
            &[0],
            &manifest_bytes,
        ]
        .concat(),
    );
    let mut unsafe_name = description.clone();
    unsafe_name.files[0].name = "../seg-00000001.afs".into();
    put(
        out,
        "checkpoint",
        "unsafe-name",
        serde_json::to_vec(&unsafe_name).expect("JSON"),
    );
    put(
        out,
        "checkpoint",
        "metadata",
        [b"{}".as_slice(), &[0], &metadata].concat(),
    );
    let mut grouped_metadata = metadata.clone();
    grouped_metadata[4..6].copy_from_slice(&2u16.to_le_bytes());
    grouped_metadata
        .extend_from_slice(br#"{"log_id":null,"membership":{"configs":[[1]],"nodes":{}}}"#);
    put(
        out,
        "checkpoint",
        "group-metadata",
        [b"{}".as_slice(), &[0], &grouped_metadata].concat(),
    );
    let _ = point_key(position);
    let _ = fs::remove_dir_all(&work);

    // Tokens: a role byte, the file, the headers.
    let file = "# a rotation in progress\nsearch Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1\nsearch b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p\nwrite mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i\nadmin Zc7YrTn4XwVqLk2oMs9PbJhUfAe3dG5i\nmetrics R1tWz8KbNxQy4LcVo6SdJmFh2UaEg7pP\n";
    let tokens = |role: u8, header: &str| {
        let mut bytes = vec![role];
        bytes.extend_from_slice(file.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(header.as_bytes());
        bytes
    };
    put(
        out,
        "tokens",
        "search",
        tokens(0, "Bearer Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1"),
    );
    put(
        out,
        "tokens",
        "search-second",
        tokens(0, "bearer b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p"),
    );
    put(
        out,
        "tokens",
        "write",
        tokens(1, "Bearer mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i"),
    );
    put(
        out,
        "tokens",
        "wrong-role",
        tokens(2, "Bearer mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i"),
    );
    put(
        out,
        "tokens",
        "padded",
        tokens(3, "Bearer  R1tWz8KbNxQy4LcVo6SdJmFh2UaEg7pP"),
    );
    put(out, "tokens", "two-headers", {
        let mut bytes = tokens(0, "Bearer Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1");
        bytes.push(0);
        bytes.extend_from_slice(b"Bearer b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p");
        bytes
    });
    put(
        out,
        "tokens",
        "short-file",
        [&[0u8][..], b"search short\n", &[0], b"Bearer short"].concat(),
    );
    println!("the seeds are in {}", out.display());
}

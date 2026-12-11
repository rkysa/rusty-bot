use super::*;
use futures::{StreamExt, TryStreamExt};
use std::sync::atomic::{AtomicUsize, Ordering};

const CEDAR: &[u8] = b"---\nname: cedar\ndescription: Read blocks\n---\n# Cedar\n";
const ELM: &[u8] = b"---\nname: elm\ndescription: >-\n  Count\n  rows\n---\n# Elm\n";

fn fixture() -> SkillCatalog {
    MemorySkillSource::new(BTreeMap::from([(
        "cedar".into(),
        BTreeMap::from([
            ("SKILL.md".into(), Bytes::from_static(CEDAR)),
            (
                "scripts/nested/count.mjs".into(),
                Bytes::from_static(b"export const count = 7;"),
            ),
            (
                "references/lines.md".into(),
                Bytes::from_static(b"first\r\nsecond\nthird"),
            ),
            ("assets/value.bin".into(), Bytes::from_static(&[0, 0xff, 1])),
        ]),
    )]))
    .unwrap()
    .into_catalog()
    .unwrap()
}

async fn contents(bundle: &SkillBundle, path: &str) -> Vec<u8> {
    let stream = bundle
        .open_file(path, 1024, CancellationToken::new())
        .await
        .unwrap();
    source::collect(stream, 1024).await.unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn stage_only_selected_assets_and_verify_exact_bytes_from_disk() {
    use std::{io::Write, os::unix::fs::FileExt};
    let bundle = fixture().get("cedar").unwrap();
    let cancel = CancellationToken::new();
    let archive = stage_bundle(
        &bundle,
        &["assets/value.bin".into()],
        MAX_ARCHIVE_BYTES,
        cancel.clone(),
    )
    .unwrap();
    let digest = archive.digest();
    assert_eq!(digest.finished(), Err(SkillError::Incomplete));
    let file = tempfile::tempfile().unwrap();
    let copy = file.try_clone().unwrap();
    let mut file = archive
        .chunks
        .try_fold(file, |mut file, bytes| async move {
            file.write_all(&bytes).unwrap();
            Ok(file)
        })
        .await
        .unwrap();
    file.flush().unwrap();
    let digest = digest.finished().unwrap();
    let loaded = open_staged_bundle(file, &digest, cancel.clone())
        .await
        .unwrap();
    assert_eq!(contents(&loaded, "assets/value.bin").await, [0, 0xff, 1]);
    assert_eq!(
        contents(&loaded, "scripts/nested/count.mjs").await,
        b"export const count = 7;"
    );
    assert_eq!(
        loaded.file_size("references/lines.md"),
        Err(SkillError::NotFound)
    );
    copy.write_all_at(b"?", archive.size - 1).unwrap();
    assert_eq!(
        open_staged_bundle(copy, &digest, cancel.clone())
            .await
            .unwrap_err(),
        SkillError::RevisionUnavailable
    );
    match loaded
        .open_file("scripts/nested/count.mjs", 64, cancel)
        .await
    {
        Err(error) => assert_eq!(error, SkillError::RevisionUnavailable),
        Ok(stream) => assert_eq!(
            source::collect(stream, 64).await.unwrap_err(),
            SkillError::RevisionUnavailable
        ),
    }
}

#[tokio::test]
async fn reads_page_utf8_lines_without_rewriting_newlines_or_opening_assets() {
    let catalog = fixture();
    let cancel = CancellationToken::new();
    let first = catalog
        .read("cedar", "references/lines.md", 1, 1, cancel.clone())
        .await
        .unwrap();
    assert_eq!(first.text, "first\r\n");
    let rest = catalog
        .read(
            "cedar",
            &first.path,
            first.next_offset.unwrap(),
            500,
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(rest.text, "second\nthird");
    assert_eq!(rest.next_offset, None);
    assert_eq!(
        catalog
            .read("cedar", "SKILL.md", 5, 1, cancel.clone())
            .await
            .unwrap()
            .text,
        "# Cedar\n"
    );
    assert_eq!(
        catalog
            .read("cedar", "../SKILL.md", 1, 1, cancel.clone())
            .await
            .unwrap_err(),
        SkillError::Invalid
    );
    assert_eq!(
        catalog
            .read("cedar", "assets/value.bin", 1, 1, cancel)
            .await
            .unwrap_err(),
        SkillError::Binary
    );
}

#[tokio::test]
async fn line_page_stops_without_draining_and_budgets_json_escaping() {
    let polls = Arc::new(AtomicUsize::new(0));
    let test_polls = polls.clone();
    let parts = [
        Bytes::from_static(b"skip\r\n\xc3"),
        Bytes::from_static(b"\xa9\r\nmore\n"),
    ];
    let stream = futures::stream::iter(parts.into_iter().map(move |part| {
        test_polls.fetch_add(1, Ordering::SeqCst);
        Ok(part)
    }))
    .chain(futures::stream::once(async {
        panic!("read beyond the requested page")
    }));
    let page = read_text_page("lines", Box::pin(stream), 2, 1)
        .await
        .unwrap();
    assert_eq!(page.text, "é\r\n");
    assert_eq!(page.next_offset, Some(3));
    assert_eq!(polls.load(Ordering::SeqCst), 2);

    let line = format!("{}\n", "\"\\".repeat(3_000));
    let chunks = [Bytes::from(line.clone()), Bytes::from(line.clone())];
    let result = read_text_page(
        "lines",
        Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))),
        1,
        3,
    )
    .await
    .unwrap();
    assert_eq!(result.text, line);
    assert_eq!(result.next_offset, Some(2));
    assert!(serde_json::to_vec(&result).unwrap().len() <= MAX_CONTROL_BYTES);
}

#[cfg(unix)]
#[tokio::test]
async fn nested_discovery_keeps_only_metadata_and_refuses_a_changed_pin() {
    let root = tempfile::tempdir().unwrap();
    let cedar = root.path().join("group/cedar");
    let elm = cedar.join("extras/elm");
    std::fs::create_dir_all(&elm).unwrap();
    std::fs::write(cedar.join("SKILL.md"), CEDAR).unwrap();
    std::fs::write(elm.join("SKILL.md"), ELM).unwrap();
    std::fs::write(elm.join("run.mjs"), b"original").unwrap();
    let size = 3 * 1024 * 1024 * 1024;
    std::fs::File::create(elm.join("model.weights"))
        .unwrap()
        .set_len(size)
        .unwrap();
    let source = Arc::new(LocalSkillSource::new(root.path()).unwrap());
    let cancel = CancellationToken::new();
    let original = SkillCatalog::load(source.clone(), cancel.clone())
        .await
        .unwrap();
    let original_elm = original.get("elm").unwrap();
    assert_eq!(original_elm.descriptor().description, "Count rows");
    assert_eq!(original_elm.file_size("model.weights"), Ok(size));
    assert_eq!(
        original.get("cedar").unwrap().files().collect::<Vec<_>>(),
        [("SKILL.md", CEDAR.len() as u64)]
    );
    assert_eq!(contents(&original_elm, "run.mjs").await, b"original");
    let reloaded = SkillCatalog::load(source.clone(), cancel.clone())
        .await
        .unwrap();
    assert_eq!(original.revision(), reloaded.revision());
    std::fs::write(elm.join("run.mjs"), b"replaced").unwrap();
    let next = SkillCatalog::load(source.clone(), cancel.clone())
        .await
        .unwrap();
    assert_ne!(original.revision(), next.revision());
    assert!(matches!(
        original_elm.open_file("run.mjs", 64, cancel.clone()).await,
        Err(SkillError::RevisionUnavailable)
    ));
    assert_eq!(
        contents(&next.get("elm").unwrap(), "run.mjs").await,
        b"replaced"
    );

    std::os::unix::fs::symlink(cedar.join("SKILL.md"), elm.join("linked.md")).unwrap();
    assert!(matches!(
        SkillCatalog::load(source, cancel).await,
        Err(SkillError::Invalid)
    ));
}

#[test]
fn rejects_mismatched_or_duplicate_frontmatter_and_cross_bundle_paths() {
    for (name, markdown) in [
        ("elm", CEDAR),
        (
            "cedar",
            b"---\nname: cedar\nname: cedar\ndescription: Read\n---\nbody\n",
        ),
        ("cedar", b"---\nname: cedar\ndescription: Read\n---\n  \n"),
    ] {
        assert!(matches!(
            MemorySkillSource::new(BTreeMap::from([(
                name.into(),
                BTreeMap::from([("SKILL.md".into(), Bytes::from_static(markdown))]),
            )])),
            Err(SkillError::Metadata)
        ));
    }
    let file = || SkillFileVersion {
        version: "version".into(),
        bytes: 3,
    };
    let entry = |root: &str, files| SkillIndexEntry {
        root: root.into(),
        description: "Example".into(),
        files,
    };
    let result = SkillIndex::new(BTreeMap::from([
        (
            "cedar".into(),
            entry(
                "cedar",
                BTreeMap::from([("SKILL.md".into(), file()), ("elm/run.mjs".into(), file())]),
            ),
        ),
        (
            "elm".into(),
            entry("cedar/elm", BTreeMap::from([("SKILL.md".into(), file())])),
        ),
    ]));
    assert!(matches!(result, Err(SkillError::Invalid)));
}

mod object_source {
    use super::*;
    use rusty_bot_workspace::{
        ObjectMetadata, ObjectRead, ObjectResult, ObjectStorage, WorkspaceResult,
    };
    use std::sync::Mutex;

    struct Store {
        opens: Mutex<Vec<String>>,
        values: Mutex<BTreeMap<String, (Bytes, String)>>,
    }

    #[async_trait::async_trait]
    impl ObjectStorage for Store {
        async fn open_read(
            &self,
            key: &str,
            max: u64,
            cancel: CancellationToken,
        ) -> ObjectResult<ObjectRead> {
            use rusty_bot_workspace::ObjectError::*;
            self.opens.lock().unwrap().push(key.to_owned());
            let (data, version) = self
                .values
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .ok_or(NotFound)?;
            let size = data.len() as u64;
            if size > max {
                return Err(Limit);
            }
            Ok(ObjectRead {
                metadata: ObjectMetadata {
                    key: key.to_owned(),
                    size,
                    content_type: None,
                    version: Some(version),
                },
                chunks: Box::pin(
                    file_stream(std::io::Cursor::new(data), size, cancel).map_err(|_| Unavailable),
                ),
            })
        }

        async fn get(&self, _: &str, _: usize, _: CancellationToken) -> WorkspaceResult<Vec<u8>> {
            unreachable!()
        }
        async fn put(&self, _: &str, _: Vec<u8>, _: CancellationToken) -> WorkspaceResult<()> {
            unreachable!()
        }
        async fn list(
            &self,
            _: &str,
            _: usize,
            _: CancellationToken,
        ) -> WorkspaceResult<Vec<String>> {
            unreachable!()
        }
        async fn delete(&self, _: &str, _: CancellationToken) -> WorkspaceResult<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn loading_and_browsing_use_manifest_only_and_replaced_version_is_refused() {
        let index = SkillIndex::new(BTreeMap::from([(
            "cedar".into(),
            SkillIndexEntry {
                root: "group/cedar".into(),
                description: "Count rows".into(),
                files: BTreeMap::from([
                    (
                        "SKILL.md".into(),
                        SkillFileVersion {
                            bytes: CEDAR.len() as u64,
                            version: "one".into(),
                        },
                    ),
                    (
                        "assets/model.bin".into(),
                        SkillFileVersion {
                            bytes: 200 * 1024 * 1024,
                            version: "model".into(),
                        },
                    ),
                ]),
            },
        )]))
        .unwrap();
        let store = Arc::new(Store {
            opens: Mutex::default(),
            values: Mutex::new(BTreeMap::from([
                (
                    "release/skill-index.json".into(),
                    (index.encode().unwrap().into(), "manifest".into()),
                ),
                (
                    "release/group/cedar/SKILL.md".into(),
                    (Bytes::from_static(CEDAR), "one".into()),
                ),
            ])),
        });
        let source = Arc::new(ObjectSkillSource::new(store.clone(), "release").unwrap());
        let cancel = CancellationToken::new();
        let catalog = SkillCatalog::load(source, cancel.clone()).await.unwrap();
        let page = SkillPageRequest::new(1, 1).unwrap();
        assert_eq!(
            catalog.list(page, cancel.clone()).await.unwrap().items[0].name,
            "cedar"
        );
        let files = catalog
            .browse("cedar", Some("assets"), page, cancel.clone())
            .await
            .unwrap();
        assert_eq!(files.items[0].bytes, 200 * 1024 * 1024);
        assert_eq!(*store.opens.lock().unwrap(), ["release/skill-index.json"]);
        assert_eq!(
            catalog
                .read("cedar", "SKILL.md", 5, 1, cancel.clone())
                .await
                .unwrap()
                .text,
            "# Cedar\n"
        );
        store
            .values
            .lock()
            .unwrap()
            .get_mut("release/group/cedar/SKILL.md")
            .unwrap()
            .1 = "two".into();
        assert_eq!(
            catalog
                .read("cedar", "SKILL.md", 5, 1, cancel)
                .await
                .unwrap_err(),
            SkillError::RevisionUnavailable
        );
    }
}

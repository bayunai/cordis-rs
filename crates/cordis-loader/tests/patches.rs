use cordis_loader::{CONFIG_VERSION, EntryOptions, EntryPatch, ExtensionsConfig, apply_patches};

fn entry(id: &str, value: i64) -> EntryOptions {
    EntryOptions::new(id, "test").with_config(toml::toml! {value=value}.into())
}
fn document(entries: Vec<EntryOptions>) -> ExtensionsConfig {
    ExtensionsConfig {
        version: CONFIG_VERSION,
        extensions: entries,
    }
}
#[test]
fn sequential_patches_resolve_tree_local_ids_inside_groups_and_preserve_base() {
    let base = document(vec![
        EntryOptions::group("group", vec![entry("same", 1)]).unwrap(),
        entry("outside", 2),
    ]);
    let patches = vec![
        EntryPatch {
            id: Some("group".into()),
            insert: Some(vec![entry("inserted", 3)]),
            ..Default::default()
        },
        EntryPatch {
            id: Some("inserted".into()),
            name: Some("test".into()),
            disabled: Some(true),
            ..Default::default()
        },
        EntryPatch {
            id: Some("same".into()),
            config: Some(toml::toml! {value=4}.into()),
            ..Default::default()
        },
    ];
    let next = apply_patches(&base, &patches).unwrap();
    let children = next.extensions[0].children().unwrap();
    assert_eq!(children[0].config["value"].as_integer(), Some(4));
    assert!(children[1].disabled);
    assert_eq!(next.extensions[1].config["value"].as_integer(), Some(2));
    assert_eq!(
        base.extensions[0].children().unwrap()[0].config["value"].as_integer(),
        Some(1)
    );
}

#[test]
fn tree_local_ids_reject_duplicates_across_groups_and_old_group_addresses() {
    let duplicate = document(vec![
        EntryOptions::group("left", vec![entry("same", 1)]).unwrap(),
        EntryOptions::group("right", vec![entry("same", 2)]).unwrap(),
    ]);
    assert!(apply_patches(&duplicate, &[]).is_err());
    let base = document(vec![
        EntryOptions::group(
            "outer",
            vec![EntryOptions::group("inner", vec![entry("leaf", 1)]).unwrap()],
        )
        .unwrap(),
    ]);
    for id in ["outer:inner:leaf", "inner:leaf"] {
        assert!(
            apply_patches(
                &base,
                &[EntryPatch {
                    id: Some(id.into()),
                    disabled: Some(true),
                    ..Default::default()
                }]
            )
            .is_err()
        );
    }
    let next = apply_patches(
        &base,
        &[EntryPatch {
            id: Some("leaf".into()),
            disabled: Some(true),
            ..Default::default()
        }],
    )
    .unwrap();
    assert!(
        next.extensions[0].children().unwrap()[0]
            .children()
            .unwrap()[0]
            .disabled
    );
    assert!(
        !base.extensions[0].children().unwrap()[0]
            .children()
            .unwrap()[0]
            .disabled
    );
}

#[test]
fn invalid_patches_fail_instead_of_skipping() {
    let base = document(vec![entry("one", 1)]);
    for patch in [
        EntryPatch {
            id: Some("missing".into()),
            disabled: Some(true),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one".into()),
            name: Some("wrong".into()),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one".into()),
            insert: Some(vec![]),
            ..Default::default()
        },
        EntryPatch {
            insert: Some(vec![entry("one", 3)]),
            ..Default::default()
        },
        EntryPatch {
            disabled: Some(true),
            ..Default::default()
        },
        EntryPatch {
            insert: Some(vec![]),
            disabled: Some(true),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one:".into()),
            ..Default::default()
        },
    ] {
        assert!(apply_patches(&base, &[patch]).is_err());
    }
}

#[test]
fn from_patches_rejects_an_invalid_intermediate_tree_even_if_later_replaced() {
    let insert = EntryPatch {
        insert: Some(vec![entry("one", 1)]),
        ..Default::default()
    };
    let invalid = EntryPatch {
        id: Some("one".into()),
        config: Some(toml::Value::String("secret".into())),
        ..Default::default()
    };
    let repair = EntryPatch {
        id: Some("one".into()),
        config: Some(toml::toml! { value = 2 }.into()),
        ..Default::default()
    };
    let err = ExtensionsConfig::from_patches(&[insert, invalid, repair]).unwrap_err();
    assert!(!err.message.contains("secret"));
}

#[test]
fn from_patches_preserves_group_lookup_and_replaces_the_entire_table() {
    let config = ExtensionsConfig::from_patches(&[
        EntryPatch {
            insert: Some(vec![
                EntryOptions::group("outer", vec![entry("one", 1)]).unwrap(),
            ]),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one".into()),
            config: Some(toml::toml! { other = 2 }.into()),
            ..Default::default()
        },
    ])
    .unwrap();
    let one = config.find_entry("one").unwrap().unwrap();
    assert_eq!(one.config, toml::Value::from(toml::toml! {other=2}));
    assert!(config.find_entry("missing").unwrap().is_none());
    assert!(config.find_entry("outer:one").is_err());
}

#[test]
fn origins_track_declarations_and_last_explicit_field_writes() {
    use cordis_loader::{EntryField, InjectConfig, PatchOrigin, compose_patches};
    let base = document(vec![entry("source", 1)]);
    let patches = [
        EntryPatch {
            insert: Some(vec![entry("one", 2)]),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one".into()),
            disabled: Some(true),
            config: Some(toml::toml! { value = 4 }.into()),
            ..Default::default()
        },
        EntryPatch {
            id: Some("one".into()),
            disabled: Some(false),
            inject: Some(InjectConfig::List(vec![])),
            ..Default::default()
        },
        EntryPatch {
            id: Some("source".into()),
            isolate: Some(Default::default()),
            ..Default::default()
        },
    ];
    let result = compose_patches(&base, &patches).unwrap();
    assert_eq!(result.config, apply_patches(&base, &patches).unwrap());
    let index = result.index;
    assert_eq!(index.declaration("source"), Some(PatchOrigin::Source));
    assert_eq!(
        index.field("source", EntryField::Isolate),
        Some(PatchOrigin::Override(3))
    );
    assert_eq!(index.declaration("one"), Some(PatchOrigin::Insert(0)));
    assert_eq!(
        index.field("one", EntryField::Group),
        Some(PatchOrigin::Insert(0))
    );
    assert_eq!(
        index.field("one", EntryField::Config),
        Some(PatchOrigin::Override(1))
    );
    assert_eq!(
        index.field("one", EntryField::Disabled),
        Some(PatchOrigin::Override(2))
    );
    assert_eq!(
        index.field("one", EntryField::Inject),
        Some(PatchOrigin::Override(2))
    );
    assert_eq!(index.field("missing", EntryField::Config), None);
}

#[test]
fn group_replacement_resets_descendant_origins_even_for_reused_ids() {
    use cordis_loader::{EntryField, PatchOrigin};
    let original = EntryOptions::group(
        "root",
        vec![EntryOptions::group("inner", vec![entry("old", 1), entry("reused", 2)]).unwrap()],
    )
    .unwrap();
    let result = ExtensionsConfig::compose_patches(&[
        EntryPatch {
            insert: Some(vec![original]),
            ..Default::default()
        },
        EntryPatch {
            id: Some("reused".into()),
            disabled: Some(true),
            ..Default::default()
        },
        EntryPatch {
            id: Some("root".into()),
            config: Some(toml::Value::try_from(vec![entry("reused", 3)]).unwrap()),
            ..Default::default()
        },
        EntryPatch {
            id: Some("root".into()),
            insert: Some(vec![entry("extra", 4)]),
            ..Default::default()
        },
    ])
    .unwrap();
    let index = result.index;
    assert_eq!(index.field_pointer("inner", EntryField::Config), None);
    assert_eq!(
        index.field_pointer("reused", EntryField::Config).as_deref(),
        Some("/patches/2/config/0/config")
    );
    assert_eq!(
        index
            .field_pointer("extra", EntryField::Disabled)
            .as_deref(),
        Some("/patches/3/insert/0/disabled")
    );
    assert_eq!(index.declaration("inner"), None);
    assert_eq!(index.declaration("old"), None);
    assert_eq!(index.declaration("root"), Some(PatchOrigin::Insert(0)));
    assert_eq!(
        index.field("root", EntryField::Config),
        Some(PatchOrigin::Override(2))
    );
    assert_eq!(index.declaration("reused"), Some(PatchOrigin::Override(2)));
    assert_eq!(
        index.field("reused", EntryField::Disabled),
        Some(PatchOrigin::Override(2))
    );
    assert_eq!(index.declaration("extra"), Some(PatchOrigin::Insert(3)));
}

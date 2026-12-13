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

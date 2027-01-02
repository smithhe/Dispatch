//! Unit tests for secret tokens, domain-separated hashing, and key-file cipher invariants.

use super::cipher::SecretCipher;
use super::error::CryptoError;
use super::hashing::{
    hash_csrf_token, hash_native_owner_token, hash_oidc_state, hash_web_session_token,
    hash_worker_token,
};
#[cfg(unix)]
use super::key_file::read_restricted_secret_file_with_expected_euid;
use super::key_file::{MAX_KEY_FILE_BYTES, write_restricted_secret_file};
#[cfg(unix)]
use super::key_parent::{
    create_key_parent_component, ensure_key_parent_dir, is_allowed_intermediate_symlink_uid,
    is_shared_system_dir, is_trusted_parent_uid, validate_key_parent_dir_on_load,
    validate_key_parent_metadata,
};
use super::tokens::{SecretToken, WORKER_TOKEN_PREFIX, generate_public_id, generate_secret_token};

#[test]
fn secret_token_redacts_debug_output_and_compares_in_constant_time() {
    let token = SecretToken::new("dsp_wrk_super_secret_token_value");
    let same = SecretToken::new("dsp_wrk_super_secret_token_value");
    let diff = SecretToken::new("dsp_wrk_different_secret_value");
    assert_eq!(token, same);
    assert_ne!(token, diff);

    let rendered = format!("{token:?}");
    assert_eq!(rendered, "[REDACTED]");
    assert!(!rendered.contains("super_secret_token_value"));
}

#[test]
fn domain_separated_hashes_never_collide_across_credential_types() {
    let raw = "same-input-material";
    assert_ne!(hash_web_session_token(raw), hash_native_owner_token(raw));
    assert_ne!(hash_web_session_token(raw), hash_worker_token(raw));
    assert_ne!(hash_native_owner_token(raw), hash_worker_token(raw));
    assert_ne!(hash_csrf_token(raw), hash_oidc_state(raw));
}

#[test]
fn generated_tokens_have_expected_prefix_and_uniqueness() {
    let a = generate_secret_token(WORKER_TOKEN_PREFIX, 32).expect("generate token a");
    let b = generate_secret_token(WORKER_TOKEN_PREFIX, 32).expect("generate token b");
    assert!(a.expose().starts_with(WORKER_TOKEN_PREFIX));
    assert!(a.expose().len() > WORKER_TOKEN_PREFIX.len() + 40);
    assert_ne!(a.expose(), b.expose());
}

#[test]
fn secret_cipher_load_or_generate_persists_reloads_and_fails_closed() {
    let dir = std::env::temp_dir().join(format!(
        "dispatch-crypto-test-{}",
        generate_public_id("", 8).expect("id")
    ));
    let key_path = dir.join("secrets.key");

    let c1 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("create key");
    let c2 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("reload key");
    let (ct, nonce) = c1.encrypt(b"aad", b"hello").expect("encrypt");
    let pt = c2
        .decrypt(b"aad", &ct, &nonce)
        .expect("decrypt with reloaded");
    assert_eq!(pt.as_slice(), b"hello");

    // Unwritable path (file used as parent directory) must fail closed.
    let bad_path = key_path.join("nested.key");
    let err = SecretCipher::load_or_generate(None, Some(&bad_path)).unwrap_err();
    assert!(matches!(err, CryptoError::KeyPersistenceFailed));

    let _ = std::fs::remove_dir_all(&dir);
}

fn restricted_tempdir() -> tempfile::TempDir {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("restricted tempdir")
    }
    #[cfg(not(unix))]
    {
        tempfile::tempdir().expect("tempdir")
    }
}

#[test]
fn secret_cipher_load_or_generate_works_in_tempdir_and_rejects_oversized_empty_and_dir() {
    let tmp = restricted_tempdir();
    let key_path = tmp.path().join("secrets.key");

    let c1 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("create in tempdir");
    let c2 = SecretCipher::load_or_generate(None, Some(&key_path)).expect("reload in tempdir");
    let (ct, nonce) = c1.encrypt(b"aad", b"payload").expect("encrypt");
    let pt = c2.decrypt(b"aad", &ct, &nonce).expect("decrypt");
    assert_eq!(pt.as_slice(), b"payload");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let file_mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(file_mode, 0o600);
    }

    // Directory path must be rejected as non-regular file.
    let dir_err = SecretCipher::load_or_generate(None, Some(tmp.path())).unwrap_err();
    assert!(matches!(dir_err, CryptoError::InvalidKeyFile { .. }));

    // Oversized (> 1 KiB) key file must be rejected even with 0600 permissions.
    let oversized = tmp.path().join("oversized.key");
    write_restricted_secret_file(&oversized, &vec![b'a'; MAX_KEY_FILE_BYTES + 1])
        .expect("write oversized");
    let over_err = SecretCipher::load_or_generate(None, Some(&oversized)).unwrap_err();
    assert!(matches!(over_err, CryptoError::InvalidKeyFile { .. }));

    // Empty key file must be rejected.
    let empty = tmp.path().join("empty.key");
    write_restricted_secret_file(&empty, b"   \n").expect("write empty");
    let empty_err = SecretCipher::load_or_generate(None, Some(&empty)).unwrap_err();
    assert!(matches!(empty_err, CryptoError::InvalidKeyFile { .. }));
}

#[cfg(unix)]
#[test]
fn secret_cipher_rejects_symlinks_permissive_modes_and_preserves_symlink_parent_perms() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = restricted_tempdir();
    let valid_key = tmp.path().join("valid.key");
    let _ = SecretCipher::load_or_generate(None, Some(&valid_key)).expect("create valid key");

    // 1. Symlink to a valid 0600 key file must be rejected (with path in error message).
    let symlink_key = tmp.path().join("link.key");
    std::os::unix::fs::symlink(&valid_key, &symlink_key).expect("create symlink");
    let sym_err = SecretCipher::load_or_generate(None, Some(&symlink_key)).unwrap_err();
    assert!(
        matches!(sym_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &symlink_key && reason.contains("symlink")),
        "expected symlink rejection, got: {sym_err}"
    );
    assert!(
        sym_err
            .to_string()
            .contains(&symlink_key.display().to_string())
    );

    // 2. Dangling symlink must also be rejected instead of created through the symlink.
    let dangling_link = tmp.path().join("dangling.key");
    std::os::unix::fs::symlink(tmp.path().join("does-not-exist.key"), &dangling_link)
        .expect("create dangling symlink");
    let dangling_err = SecretCipher::load_or_generate(None, Some(&dangling_link)).unwrap_err();
    assert!(
        matches!(dangling_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &dangling_link && reason.contains("symlink")),
        "expected dangling symlink rejection, got: {dangling_err}"
    );

    // 3. Group/world-readable key files (`0644`, `0640`, `0604`) must be rejected with path.
    for bad_mode in [0o644, 0o640, 0o604] {
        let perm_key = tmp.path().join(format!("perm-{bad_mode:o}.key"));
        write_restricted_secret_file(&perm_key, b"0123456789abcdef0123456789abcdef")
            .expect("write key");
        std::fs::set_permissions(&perm_key, std::fs::Permissions::from_mode(bad_mode))
            .expect("chmod");
        let err = SecretCipher::load_or_generate(None, Some(&perm_key)).unwrap_err();
        assert!(
            matches!(err, CryptoError::InsecureKeyFilePermissions { ref path, mode } if path == &perm_key && mode == bad_mode),
            "expected InsecureKeyFilePermissions({bad_mode:o}), got: {err}"
        );
        assert!(err.to_string().contains(&perm_key.display().to_string()));
    }

    // 4. Symlinked parent directory must fail closed on BOTH create and reload (including
    //    with trailing `/` or `/.` components) and never chmod the symlink target or create
    //    a key file through the symlink.
    let real_parent = tmp.path().join("real-parent");
    std::fs::create_dir(&real_parent).expect("mkdir");
    std::fs::set_permissions(&real_parent, std::fs::Permissions::from_mode(0o755))
        .expect("chmod 0755");
    let link_parent = tmp.path().join("link-parent");
    std::os::unix::fs::symlink(&real_parent, &link_parent).expect("symlink parent");
    let through_link = link_parent.join("created.key");
    let create_via_symlink_err =
        SecretCipher::load_or_generate(None, Some(&through_link)).unwrap_err();
    assert!(
        matches!(create_via_symlink_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &through_link && reason.contains("symlink")),
        "creating key via symlinked parent must fail closed, got: {create_via_symlink_err}"
    );
    assert!(
        !real_parent.join("created.key").exists(),
        "key file must not be created through a symlinked parent"
    );
    let parent_mode = std::fs::metadata(&real_parent)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        parent_mode, 0o755,
        "load_or_generate must not chmod through a symlinked parent directory"
    );

    // Trailing `/` and `/.` on a symlinked parent must also be rejected consistently.
    let current_euid = rustix::process::geteuid().as_raw();
    for normalized_candidate in [
        std::path::PathBuf::from(format!("{}/", link_parent.display())),
        std::path::PathBuf::from(format!("{}/.", link_parent.display())),
    ] {
        let err =
            ensure_key_parent_dir(&through_link, &normalized_candidate, current_euid).unwrap_err();
        assert!(
            matches!(err, CryptoError::InvalidKeyFile { reason, .. } if reason.contains("symlink")),
            "ensure_key_parent_dir must reject symlinked parent `{}`: {err}",
            normalized_candidate.display()
        );
    }
    let dot_through_link =
        std::path::PathBuf::from(format!("{}/./created.key", link_parent.display()));
    let dot_create_err = SecretCipher::load_or_generate(None, Some(&dot_through_link)).unwrap_err();
    assert!(
        matches!(dot_create_err, CryptoError::InvalidKeyFile { reason, .. } if reason.contains("symlink")),
        "create via `link/./created.key` must fail closed, got: {dot_create_err}"
    );

    // Creating directly in `real_parent` (0o755) succeeds and tightens it to 0o700, while
    // reloading the existing key via `link_parent` (both directly and with `/.`) still fails
    // closed consistently.
    let direct_key = real_parent.join("existing.key");
    let _ = SecretCipher::load_or_generate(None, Some(&direct_key))
        .expect("create key directly in real parent");
    let tightened_mode = std::fs::metadata(&real_parent)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        tightened_mode, 0o700,
        "direct key creation in a 0o755 parent should tighten it to 0o700"
    );
    for reload_path in [
        link_parent.join("existing.key"),
        std::path::PathBuf::from(format!("{}/./existing.key", link_parent.display())),
    ] {
        let reload_via_symlink_err =
            SecretCipher::load_or_generate(None, Some(&reload_path)).unwrap_err();
        assert!(
            matches!(reload_via_symlink_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &reload_path && reason.contains("symlink")),
            "loading existing key via symlinked parent `{}` must fail closed, got: {reload_via_symlink_err}",
            reload_path.display()
        );
    }

    // 5. Both creating and loading a key in a non-sticky group/world-writable parent must
    //    fail closed without chmodding the parent or creating the file.
    for bad_parent_mode in [0o770, 0o775, 0o777] {
        let unsafe_parent = tmp
            .path()
            .join(format!("unsafe-parent-{bad_parent_mode:o}"));
        std::fs::create_dir(&unsafe_parent).expect("mkdir unsafe parent");
        std::fs::set_permissions(
            &unsafe_parent,
            std::fs::Permissions::from_mode(bad_parent_mode),
        )
        .expect("chmod unsafe parent");
        let unsafe_create_key = unsafe_parent.join("new.key");
        let create_err =
            SecretCipher::load_or_generate(None, Some(&unsafe_create_key)).unwrap_err();
        assert!(
            matches!(create_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &unsafe_create_key && reason.contains("sticky")),
            "expected non-sticky writable parent create rejection for {bad_parent_mode:o}, got: {create_err}"
        );
        assert!(!unsafe_create_key.exists());
        let mode_after_create = std::fs::metadata(&unsafe_parent)
            .expect("metadata after rejected create")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode_after_create, bad_parent_mode,
            "rejected non-sticky writable parent must not have permissions mutated"
        );

        let unsafe_key = unsafe_parent.join("secrets.key");
        write_restricted_secret_file(&unsafe_key, b"0123456789abcdef0123456789abcdef")
            .expect("write key");
        let err = SecretCipher::load_or_generate(None, Some(&unsafe_key)).unwrap_err();
        assert!(
            matches!(err, CryptoError::InvalidKeyFile { ref path, reason } if path == &unsafe_key && reason.contains("sticky")),
            "expected non-sticky writable parent load rejection for {bad_parent_mode:o}, got: {err}"
        );
        assert!(err.to_string().contains(&unsafe_key.display().to_string()));
    }
}

#[cfg(unix)]
#[test]
fn secret_cipher_verifies_key_file_owner_uid_and_rejects_invalid_utf8() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = restricted_tempdir();
    let sticky_dir = tmp.path().join("sticky-uid-check");
    std::fs::create_dir(&sticky_dir).expect("mkdir sticky dir");
    std::fs::set_permissions(&sticky_dir, std::fs::Permissions::from_mode(0o1777))
        .expect("chmod 0o1777");

    let key_path = sticky_dir.join("secrets.key");
    let _ =
        SecretCipher::load_or_generate(None, Some(&key_path)).expect("create key in sticky dir");

    let current_euid = rustix::process::geteuid().as_raw();
    let loaded = read_restricted_secret_file_with_expected_euid(&key_path, current_euid)
        .expect("owner matching current euid must succeed");
    assert!(loaded.is_some());

    let foreign_euid = current_euid.wrapping_add(1);
    let owner_err = read_restricted_secret_file_with_expected_euid(&key_path, foreign_euid)
        .expect_err("owner UID mismatch must fail closed");
    assert!(
        matches!(owner_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &key_path && reason.contains("owned")),
        "expected InvalidKeyFile on owner UID mismatch, got: {owner_err}"
    );
    assert!(
        owner_err
            .to_string()
            .contains(&key_path.display().to_string())
    );

    // Invalid UTF-8 bytes in a 0600 key file must be rejected cleanly with InvalidKeyFile.
    let invalid_utf8 = tmp.path().join("invalid-utf8.key");
    write_restricted_secret_file(&invalid_utf8, &[0xff, 0xfe, 0xfd, 0x80])
        .expect("write invalid utf8 key");
    let utf8_err = SecretCipher::load_or_generate(None, Some(&invalid_utf8)).unwrap_err();
    assert!(
        matches!(utf8_err, CryptoError::InvalidKeyFile { ref path, reason } if path == &invalid_utf8 && reason.contains("UTF-8")),
        "expected InvalidKeyFile on invalid UTF-8 key file, got: {utf8_err}"
    );
}

#[cfg(unix)]
#[test]
fn secret_cipher_preserves_sticky_bit_shared_dir_without_chmodding() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = restricted_tempdir();
    let sticky_dir = tmp.path().join("sticky-shared");
    std::fs::create_dir(&sticky_dir).expect("mkdir sticky dir");
    std::fs::set_permissions(&sticky_dir, std::fs::Permissions::from_mode(0o1777))
        .expect("chmod 0o1777");

    let sticky_meta = std::fs::symlink_metadata(&sticky_dir).expect("metadata");
    assert!(
        is_shared_system_dir(&sticky_dir, &sticky_meta),
        "sticky-bit 0o1777 directory must be recognized as shared"
    );

    let key_path = sticky_dir.join("secrets.key");
    let c1 = SecretCipher::load_or_generate(None, Some(&key_path))
        .expect("create key in sticky 0o1777 dir");
    let c2 = SecretCipher::load_or_generate(None, Some(&key_path))
        .expect("reload key from sticky 0o1777 dir");
    let (ct, nonce) = c1.encrypt(b"aad", b"sticky-ok").expect("encrypt");
    let pt = c2.decrypt(b"aad", &ct, &nonce).expect("decrypt");
    assert_eq!(pt.as_slice(), b"sticky-ok");

    let mode_after = std::fs::metadata(&sticky_dir)
        .expect("metadata after")
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(
        mode_after, 0o1777,
        "is_shared_system_dir must preserve 0o1777 sticky directory permissions without chmodding"
    );
}

#[cfg(unix)]
fn assert_key_path_rejected(key: &std::path::Path, expected: &str) {
    let err = SecretCipher::load_or_generate(None, Some(key)).unwrap_err();
    assert!(
        matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
            if path == key && reason.contains(expected)),
        "expected {expected} rejection, got {err}"
    );
}

#[cfg(unix)]
#[test]
fn secret_cipher_rejects_intermediate_symlinks_and_dot_dot_with_existing_parent() {
    use std::os::unix::fs::{PermissionsExt as _, lchown, symlink};

    let tmp = restricted_tempdir();
    let leaf = tmp.path().join("existing-sub");
    std::fs::create_dir(&leaf).expect("create leaf");
    std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let link = tmp.path().join("user-link");
    symlink(tmp.path(), &link).expect("create intermediate symlink");
    if rustix::process::geteuid().is_root() {
        validate_key_parent_dir_on_load(&link.join("existing-sub/secrets.key"), 0)
            .expect("allow a root-owned intermediate symlink");
        lchown(&link, Some(1), None).expect("give symlink a non-root owner");
    }

    let direct = leaf.join("secrets.key");
    for (parent, reason) in [
        (link.join("existing-sub"), "symlink"),
        (leaf.join("..").join("existing-sub"), "`..`"),
    ] {
        let key = parent.join("secrets.key");
        assert_key_path_rejected(&key, reason);
        assert!(!direct.exists());
        assert_eq!(
            std::fs::metadata(&leaf).unwrap().permissions().mode() & 0o777,
            0o755
        );
        write_restricted_secret_file(&direct, b"existing key").expect("write key directly");
        assert_key_path_rejected(&key, reason);
        std::fs::remove_file(&direct).expect("remove key");
    }

    let missing = tmp.path().join("missing");
    assert_key_path_rejected(&missing.join("../secrets.key"), "`..`");
    assert!(!missing.exists());
}

#[cfg(unix)]
#[test]
fn secret_cipher_rejects_writable_ancestors_before_creation_and_on_load() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = restricted_tempdir();
    let euid = rustix::process::geteuid().as_raw();
    for mode in [0o775, 0o777] {
        let ancestor = tmp.path().join(format!("writable-{mode:o}"));
        std::fs::create_dir(&ancestor).expect("create ancestor");
        std::fs::set_permissions(&ancestor, std::fs::Permissions::from_mode(mode))
            .expect("chmod ancestor");
        let leaf = ancestor.join("sub");
        let key = leaf.join("secrets.key");
        assert_key_path_rejected(&key, "sticky");
        // An existing directory deterministically exercises the mkdir race branch.
        for err in [
            create_key_parent_component(&key, &ancestor, euid).unwrap_err(),
            validate_key_parent_dir_on_load(&key, euid).unwrap_err(),
        ] {
            assert!(
                matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
                    if path == &key && reason.contains("sticky")),
                "expected writable ancestor rejection, got {err}"
            );
        }
        assert!(!leaf.exists());

        std::fs::create_dir(&leaf).expect("create leaf");
        std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o700))
            .expect("chmod leaf");
        write_restricted_secret_file(&key, b"existing key").expect("write key directly");
        assert_key_path_rejected(&key, "sticky");
    }
}

#[cfg(unix)]
#[test]
fn secret_cipher_rejects_untrusted_parent_uid_and_non_root_intermediate_symlinks() {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    // Pure owner/symlink policy predicates work identically regardless of runner UID.
    assert!(is_trusted_parent_uid(1000, 1000));
    assert!(is_trusted_parent_uid(0, 1000));
    assert!(!is_trusted_parent_uid(1001, 1000));
    assert!(!is_trusted_parent_uid(1000, 0));
    assert!(is_allowed_intermediate_symlink_uid(0));
    assert!(!is_allowed_intermediate_symlink_uid(1000));

    let current_euid = rustix::process::geteuid().as_raw();
    let tmp = restricted_tempdir();

    // 1. Multi-segment missing parent under a real directory succeeds and sets 0o700 on leaf.
    let nested_parent = tmp.path().join("nested-a").join("nested-b");
    let nested_key = nested_parent.join("secrets.key");
    let c1 = SecretCipher::load_or_generate(None, Some(&nested_key))
        .expect("multi-segment missing parent must be created cleanly");
    let c2 = SecretCipher::load_or_generate(None, Some(&nested_key))
        .expect("reload from multi-segment parent must succeed");
    let (ct, nonce) = c1.encrypt(b"aad", b"nested-ok").expect("encrypt");
    assert_eq!(
        c2.decrypt(b"aad", &ct, &nonce).expect("decrypt").as_slice(),
        b"nested-ok"
    );
    let nested_mode = std::fs::metadata(&nested_parent)
        .expect("nested parent metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(nested_mode, 0o700);

    // 2. Root-owned sticky system directory (e.g. canonical `/tmp` or `/private/tmp`) stays
    //    accepted even when `expected_euid` is a non-root UID.
    if let Ok(canon_tmp) = std::fs::canonicalize(std::env::temp_dir())
        && let Ok(tmp_meta) = std::fs::symlink_metadata(&canon_tmp)
        && !tmp_meta.file_type().is_symlink()
        && tmp_meta.is_dir()
        && tmp_meta.uid() == 0
        && (tmp_meta.permissions().mode() & 0o1000 != 0)
    {
        let synthetic_key = canon_tmp.join("dispatch-parent-uid-check.key");
        validate_key_parent_metadata(&synthetic_key, &tmp_meta, 12_345)
            .expect("root-owned sticky system dir must remain accepted");
        validate_key_parent_dir_on_load(&synthetic_key, 12_345)
            .expect("root-owned sticky system dir must pass load validation");

        // Also verify file-owner UID check independently of parent UID when parent is root.
        if current_euid != 0 {
            let key_in_tmp = tempfile::Builder::new()
                .prefix("dispatch-file-uid-test-")
                .tempfile_in(&canon_tmp)
                .expect("tempfile in canonical tmp");
            std::fs::write(key_in_tmp.path(), b"0123456789abcdef0123456789abcdef")
                .expect("write key");
            std::fs::set_permissions(key_in_tmp.path(), std::fs::Permissions::from_mode(0o600))
                .expect("chmod 0o600");
            let foreign_euid = current_euid.wrapping_add(1).max(1);
            let file_owner_err =
                read_restricted_secret_file_with_expected_euid(key_in_tmp.path(), foreign_euid)
                    .expect_err("file owned by another UID in root-owned dir must fail closed");
            assert!(
                matches!(
                    file_owner_err,
                    CryptoError::InvalidKeyFile { ref path, reason }
                    if path == key_in_tmp.path()
                        && reason == "key file must be owned by the current effective user"
                ),
                "expected file-owner InvalidKeyFile, got: {file_owner_err}"
            );
        }
    }

    // 3. Untrusted parent directory UID (non-root, != expected_euid) must fail closed on
    //    validate_key_parent_metadata, validate_key_parent_dir_on_load, and
    //    ensure_key_parent_dir without mutating parent permissions.
    if current_euid != 0 {
        let foreign_euid = if current_euid == u32::MAX {
            1
        } else {
            current_euid + 1
        };
        let parent_dir = tmp.path().join("foreign-uid-parent");
        std::fs::create_dir(&parent_dir).expect("mkdir parent_dir");
        std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o755))
            .expect("chmod 0o755");
        let key_in_parent = parent_dir.join("secrets.key");
        let parent_meta = std::fs::symlink_metadata(&parent_dir).expect("parent meta");

        let meta_err = validate_key_parent_metadata(&key_in_parent, &parent_meta, foreign_euid)
            .expect_err("untrusted parent UID must fail metadata validation");
        assert!(
            matches!(
                meta_err,
                CryptoError::InvalidKeyFile { ref path, reason }
                if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
            ),
            "expected untrusted parent UID error, got: {meta_err}"
        );

        let load_err = validate_key_parent_dir_on_load(&key_in_parent, foreign_euid)
            .expect_err("untrusted parent UID must fail load validation");
        assert!(
            matches!(
                load_err,
                CryptoError::InvalidKeyFile { ref path, reason }
                if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
            ),
            "expected untrusted parent UID load error, got: {load_err}"
        );

        let ensure_err = ensure_key_parent_dir(&key_in_parent, &parent_dir, foreign_euid)
            .expect_err("untrusted parent UID must fail ensure_key_parent_dir");
        assert!(
            matches!(
                ensure_err,
                CryptoError::InvalidKeyFile { ref path, reason }
                if path == &key_in_parent && reason.contains("parent directory") && reason.contains("owned")
            ),
            "expected untrusted parent UID ensure error, got: {ensure_err}"
        );
        let mode_after = std::fs::metadata(&parent_dir)
            .expect("metadata after rejected ensure")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode_after, 0o755,
            "rejected untrusted-UID parent must not have permissions mutated"
        );

        let missing = parent_dir.join("missing");
        let key = missing.join("secrets.key");
        for err in [
            ensure_key_parent_dir(&key, &missing, foreign_euid).unwrap_err(),
            validate_key_parent_dir_on_load(&key, foreign_euid).unwrap_err(),
        ] {
            assert!(
                matches!(err, CryptoError::InvalidKeyFile { ref path, reason }
                if path == &key && reason.contains("owned"))
            );
        }
        assert!(!missing.exists());

        // 4. Missing multi-segment parent traversing a non-root-owned intermediate symlink
        //    must fail closed without creating subdirectories inside the symlink target.
        let symlink_target = tmp.path().join("intermediate-target");
        std::fs::create_dir(&symlink_target).expect("mkdir intermediate target");
        let intermediate_link = tmp.path().join("user-intermediate-link");
        std::os::unix::fs::symlink(&symlink_target, &intermediate_link)
            .expect("symlink intermediate");
        let missing_via_link = intermediate_link.join("sub-a").join("sub-b");
        let key_via_link = missing_via_link.join("secrets.key");
        let inter_err = ensure_key_parent_dir(&key_via_link, &missing_via_link, current_euid)
            .expect_err("non-root-owned intermediate symlink must be rejected");
        assert!(
            matches!(
                inter_err,
                CryptoError::InvalidKeyFile { ref path, reason }
                if path == &key_via_link && reason.contains("symlink")
            ),
            "expected intermediate symlink rejection, got: {inter_err}"
        );
        assert!(
            !symlink_target.join("sub-a").exists(),
            "must not create missing subdirectories through a non-root-owned intermediate symlink"
        );
    }
}

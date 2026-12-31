// Project:   scalo
// File:      crates/scalo/tests/geoip_default_data_dir.rs
// Purpose:   An app's default data_dir reaches every config that omits the key
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The default is process-wide and set once, so its cases share this file.

#![cfg(feature = "geoip-download")]

use std::path::PathBuf;

use scalo::geoip_download::{AutoDownloadConfig, GeoIpConfig};

#[test]
fn an_app_default_data_dir_reaches_a_section_that_omits_it() {
    assert_eq!(
        AutoDownloadConfig::default().data_dir,
        PathBuf::from("/var/lib/geoip"),
        "nothing set: scalo's own directory"
    );

    AutoDownloadConfig::set_default_data_dir("/var/lib/app/geoip").unwrap();

    let cases = [
        ("{}", "/var/lib/app/geoip"),
        (
            r#"{"auto_download": {"max_age_days": 7}}"#,
            "/var/lib/app/geoip",
        ),
        (r#"{"auto_download": {"data_dir": "/srv/geo"}}"#, "/srv/geo"),
    ];
    for (json, want) in cases {
        let config: GeoIpConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.auto_download.data_dir, PathBuf::from(want), "{json}");
    }
    assert_eq!(
        AutoDownloadConfig::default().data_dir,
        PathBuf::from("/var/lib/app/geoip")
    );

    assert_eq!(
        AutoDownloadConfig::set_default_data_dir("/elsewhere"),
        Err(PathBuf::from("/elsewhere")),
        "the first call wins"
    );
    assert_eq!(
        AutoDownloadConfig::default().data_dir,
        PathBuf::from("/var/lib/app/geoip")
    );
}

//! Direct regressions for fuzz findings (the replay in `corpus_replay.rs` covers the inputs).

/// rest_json: the default serde_json float parser is up to 1 ULP off, so a number parsed,
/// printed and parsed again changed value. `float_roundtrip` (workspace serde_json) fixes it.
#[test]
fn json_floats_round_trip_exactly() {
    for s in [
        "4444444444444448888",
        "2229999999999999999999999999999999999999999999999999999992",
        "666666666666666666666666666666666666666666666666660",
    ] {
        let v1: serde_json::Value = serde_json::from_str(s).unwrap();
        let v2: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&v1).unwrap()).unwrap();
        assert_eq!(v1, v2, "{s}");
    }
}

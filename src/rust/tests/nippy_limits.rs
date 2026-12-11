use datalevin_codec::nippy::{
    Decoder, ErrorKind, Keyword, Limits, SharedDictionary, Value, fast_freeze,
    fast_thaw_with_limits,
};

fn dictionary_hash(kind: u8, text: &str) -> u64 {
    // Mirrors SharedDictionary::new: FNV-1a over (kind, text), chained
    // from the fixed seed. Kept in the test so the wire fixture does not
    // depend on a private field.
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let mut h = (OFFSET ^ u64::from(kind)).wrapping_mul(PRIME);
    for byte in text.bytes() {
        h = (h ^ u64::from(byte)).wrapping_mul(PRIME);
    }
    OFFSET.wrapping_mul(PRIME).wrapping_add(h)
}

fn check_budget(wire: &[u8], expected: &Value, nodes: usize, depth: usize) {
    let limits = Limits {
        max_values: nodes,
        max_allocation_bytes: nodes * std::mem::size_of::<Value>(),
        max_depth: depth,
        ..Limits::default()
    };
    assert_eq!(fast_thaw_with_limits(wire, limits).unwrap(), *expected);
    for insufficient in [
        Limits {
            max_values: nodes - 1,
            ..limits
        },
        Limits {
            max_allocation_bytes: limits.max_allocation_bytes - 1,
            ..limits
        },
        Limits {
            max_depth: depth - 1,
            ..limits
        },
    ] {
        assert_eq!(
            fast_thaw_with_limits(wire, insufficient).unwrap_err().kind,
            ErrorKind::LimitExceeded
        );
    }
}

#[test]
fn small_vectors_obey_exact_node_byte_and_depth_budgets() {
    for length in 0..=4 {
        let value = Value::Vector(vec![Value::Vector(vec![Value::Null; length])]);
        let wire = fast_freeze(&value).unwrap();
        check_budget(&wire, &value, 2 + length, if length == 0 { 1 } else { 2 });
        for prefix in 0..wire.len() {
            assert!(fast_thaw_with_limits(&wire[..prefix], Limits::default()).is_err());
        }
    }
}

#[test]
fn cached_collections_charge_definitions_copies_and_expansions() {
    // Root, cache markers, definition, owned cache copy, and expanded
    // reference, plus one bytes-only slot for the cache entry's own
    // metadata. Measure both minima directly (node charges and byte
    // charges are no longer coupled 1:1 since the metadata slot).
    let wire = [113, 59, 113, 3, 3, 59];
    let value = Value::Vector(vec![Value::Vector(vec![Value::Null; 2]); 2]);
    let slot = std::mem::size_of::<Value>();
    let min_bytes = {
        let mut lo = 0usize;
        let mut hi = 1usize;
        let fits = |b: usize| {
            fast_thaw_with_limits(
                &wire,
                Limits { max_values: 1000, max_allocation_bytes: b, ..Limits::default() },
            )
            .is_ok()
        };
        while !fits(hi) { lo = hi; hi *= 2; }
        while lo + 1 < hi { let m = lo + (hi - lo) / 2; if fits(m) { hi = m } else { lo = m } }
        hi
    };
    let min_nodes = {
        let mut lo = 0usize;
        let mut hi = 1usize;
        let fits = |n: usize| {
            fast_thaw_with_limits(
                &wire,
                Limits { max_values: n, max_allocation_bytes: usize::MAX / 2, ..Limits::default() },
            )
            .is_ok()
        };
        while !fits(hi) { lo = hi; hi *= 2; }
        while lo + 1 < hi { let m = lo + (hi - lo) / 2; if fits(m) { hi = m } else { lo = m } }
        hi
    };
    // 12 node charges (definitions + copies + expansion) and 13 slots of
    // bytes (the extra slot is the cache metadata charge).
    assert_eq!(min_nodes, 12);
    assert_eq!(min_bytes, 13 * slot);
    assert_eq!(fast_thaw_with_limits(&wire, Limits { max_values: min_nodes, max_allocation_bytes: min_bytes, max_depth: 3, ..Limits::default() }).unwrap(), value);
    assert_eq!(
        fast_thaw_with_limits(&wire, Limits { max_values: min_nodes - 1, max_allocation_bytes: min_bytes, ..Limits::default() }).unwrap_err().kind,
        ErrorKind::LimitExceeded
    );
    assert_eq!(
        fast_thaw_with_limits(&wire, Limits { max_values: min_nodes, max_allocation_bytes: min_bytes - 1, ..Limits::default() }).unwrap_err().kind,
        ErrorKind::LimitExceeded
    );
}

#[test]
fn shared_dictionary_keyword_hits_do_not_recharge_name_bytes() {
    // Dictionary tag 124, one-entry hash (computed below from the public
    // dictionary), then a two-element vector referencing entry zero twice.
    // The second reference is the regression: it used to charge the full
    // keyword name again even though `Keyword::clone` only bumps an Arc.
    let name = "k".repeat(1024);
    let dictionary = SharedDictionary::new(vec![Value::Keyword(name.clone().into())])
        .expect("dictionary");
    let hash = dictionary_hash(0, &format!(":{name}"));
    let mut wire = vec![124, 0, 1];
    wire.extend_from_slice(&hash.to_be_bytes());
    wire.extend_from_slice(&[113, 59, 59]);

    // Charges: wrapper node + vector node + (value_into + cached()) per
    // hit = 6 structural Value slots, and NO keyword-name bytes for hits.
    // (Under the old accounting each hit also charged the 1024-byte name.)
    let limits = Limits {
        max_values: 100,
        max_allocation_bytes: 6 * std::mem::size_of::<Value>(),
        ..Limits::default()
    };
    let value = Decoder::new(&wire, limits)
        .unwrap()
        .with_dictionary(&dictionary)
        .read_value()
        .expect("shared keyword hits fit structural budget");
    assert_eq!(
        value,
        Value::Vector(vec![
            Value::Keyword(Keyword::from(name.clone())),
            Value::Keyword(name.into()),
        ])
    );

    // A dictionary string still owns bytes on clone and must be charged.
    let text = "t".repeat(1024);
    let dictionary = SharedDictionary::new(vec![Value::Text(text.clone())]).expect("dictionary");
    let hash = dictionary_hash(1, &text);
    let mut wire = vec![124, 0, 1];
    wire.extend_from_slice(&hash.to_be_bytes());
    wire.extend_from_slice(&[113, 59, 59]);
    let limits = Limits {
        max_values: 100,
        max_allocation_bytes: 6 * std::mem::size_of::<Value>() + 2 * text.len() - 1,
        ..Limits::default()
    };
    assert_eq!(
        Decoder::new(&wire, limits)
            .unwrap()
            .with_dictionary(&dictionary)
            .read_value()
            .unwrap_err()
            .kind,
        ErrorKind::LimitExceeded
    );
}

fn min_allocation_budget(wire: &[u8]) -> usize {
    let fits = |budget: usize| {
        fast_thaw_with_limits(
            wire,
            Limits {
                max_values: 1000,
                max_allocation_bytes: budget,
                ..Limits::default()
            },
        )
        .is_ok()
    };
    let (mut lo, mut hi) = (0usize, 1usize);
    while !fits(hi) {
        lo = hi;
        hi *= 2;
    }
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if fits(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

#[test]
fn session_keyword_cache_hits_do_not_recharge_name_bytes() {
    // [keyword, keyword, cached keyword]. The producer emits the second
    // occurrence as a cache definition and the third as a reference to
    // entry 2. The plain keyword pays its name once; the definition pays
    // for the returned value plus the session-cached copy; the final hit
    // must pay only its structural Value slot.
    let name = "k".repeat(1024);
    let expected = Value::Vector(vec![Value::Keyword(name.clone().into()); 3]);
    let wire = fast_freeze(&expected).expect("freeze");
    let keyword_min = min_allocation_budget(&wire);
    // Definitions still pay for the two owned names (returned plain
    // value + session cache copy).
    assert!(
        keyword_min >= 2 * name.len(),
        "definitions still charge owned names: {keyword_min}"
    );
    // Doubling the name grows the minimum by exactly the three owned
    // definition charges: the plain value, the cache definition's inner
    // read, and its re-charge for the session copy. The final element is
    // a definition wrapping a cache hit; under the old accounting its
    // hit replayed the name and the wrapping re-charged it again (5
    // payloads total, growth 5120). With shared-Arc hits it adds none.
    let long_name = "k".repeat(2048);
    let long_expected = Value::Vector(vec![Value::Keyword(long_name.clone().into()); 3]);
    let long_wire = fast_freeze(&long_expected).expect("freeze");
    let long_min = min_allocation_budget(&long_wire);
    let growth = long_min - keyword_min;
    assert!(
        (3000..3600).contains(&growth),
        "expected 3 definition payloads of growth, got {growth} (kw_min={keyword_min}, long_min={long_min})"
    );
}

#[test]
fn pairs_reserve_is_bounded_by_allocation_budget() {
    // A map with 512 entries: three bytes of wire per entry at minimum is
    // not the constraint here — the allocation budget is. With room for
    // only 16 pair slots (plus the map node itself), decoding must fail
    // with LimitExceeded before any oversized reserve is attempted; the
    // important part is that it fails as a limit, not by allocating the
    // full 512-entry reserve and succeeding.
    let mut entries = Vec::new();
    for i in 0..512_i64 {
        entries.push((Value::Long(i), Value::Null));
    }
    let wire = fast_freeze(&Value::Map(entries)).unwrap();
    let limits = Limits {
        max_allocation_bytes: std::mem::size_of::<Value>()
            + 16 * std::mem::size_of::<(Value, Value)>(),
        ..Limits::default()
    };
    assert_eq!(
        fast_thaw_with_limits(&wire, limits).unwrap_err().kind,
        ErrorKind::LimitExceeded
    );
}

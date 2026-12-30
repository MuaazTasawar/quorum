use super::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Unit;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Wrapped(u32);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum Kind {
    Nothing,
    One(u16),
    Two(bool, String),
    Named { inner: Box<Kind>, list: Vec<u8> },
}

/// Something of every type the format has.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Everything {
    unsigned: (u8, u16, u32, u64),
    signed: (i8, i16, i32, i64),
    flags: [bool; 2],
    unit: Unit,
    empty: (),
    wrapped: Wrapped,
    text: String,
    maybe: Option<String>,
    nothing: Option<u64>,
    kinds: Vec<Kind>,
    map: BTreeMap<String, Vec<u8>>,
    set: BTreeSet<u64>,
}

fn everything() -> Everything {
    Everything {
        unsigned: (1, 0x0203, 0x0405_0607, 0x0809_0A0B_0C0D_0E0F),
        signed: (-1, -2, -3, i64::MIN),
        flags: [true, false],
        unit: Unit,
        empty: (),
        wrapped: Wrapped(7),
        text: "h\u{e9}".into(),
        maybe: Some("x".into()),
        nothing: None,
        kinds: vec![
            Kind::Nothing,
            Kind::One(300),
            Kind::Two(true, "t".into()),
            Kind::Named {
                inner: Box::new(Kind::One(1)),
                list: vec![9, 8],
            },
        ],
        map: BTreeMap::from([("a".into(), vec![1]), ("b".into(), vec![])]),
        set: BTreeSet::from([5, 6]),
    }
}

/// What `bincode` 1.3.3 made of it.
const RECORDED: &str = "010302070605040f0e0d0c0b0a0908fffefffdffffff0000000000000080010007000000030000000000000068c3a90101000000000000007800040000000000000000000000010000002c010200000001010000000000000074030000000100000001000200000000000000090802000000000000000100000000000000610100000000000000010100000000000000620000000000000000020000000000000005000000000000000600000000000000";

fn recorded() -> Vec<u8> {
    let pairs = RECORDED.as_bytes().chunks(2);
    pairs
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn everything_is_encoded_as_bincode_did() {
    assert_eq!(to_vec(&everything()).unwrap(), recorded());
    assert_eq!(
        encoded_size(&everything()).unwrap() as usize,
        recorded().len()
    );
    assert_eq!(from_slice::<Everything>(&recorded()).unwrap(), everything());
}

#[test]
fn damage_is_an_error_or_another_value_but_never_a_crash() {
    let sound = recorded();
    for at in 0..sound.len() {
        for value in [0, 1, 2, 0x7F, 0xFF, sound[at] ^ 1] {
            let mut damaged = sound.clone();
            damaged[at] = value;
            if let Ok(read) = from_slice::<Everything>(&damaged) {
                // Whatever it is, it is what those bytes say.
                let again = to_vec(&read).unwrap();
                assert_eq!(from_slice::<Everything>(&again).unwrap(), read);
            }
        }
        let cut = from_slice::<Everything>(&sound[..at]);
        assert!(matches!(cut, Err(Error::TooShort)), "{at}: {cut:?}");
    }
}

#[test]
fn a_length_beyond_the_end_reserves_no_memory() {
    let mut endless = u64::MAX.to_le_bytes().to_vec();
    endless.extend_from_slice(b"abc");
    for error in [
        from_slice::<String>(&endless).unwrap_err(),
        from_slice::<Vec<u8>>(&endless).unwrap_err(),
        from_slice::<BTreeMap<u64, u64>>(&endless).unwrap_err(),
    ] {
        assert!(matches!(error, Error::TooShort), "{error}");
    }
}

#[test]
fn what_no_value_can_be_is_refused() {
    assert!(matches!(
        from_slice::<bool>(&[2]),
        Err(Error::Invalid {
            what: "bool",
            found: 2
        })
    ));
    assert!(matches!(
        from_slice::<Option<u8>>(&[7, 0]),
        Err(Error::Invalid {
            what: "Option",
            found: 7
        })
    ));
    let not_text = [1, 0, 0, 0, 0, 0, 0, 0, 0xFF];
    assert!(matches!(
        from_slice::<String>(&not_text),
        Err(Error::NotUtf8)
    ));
    let unknown = from_slice::<Kind>(&[4, 0, 0, 0]).unwrap_err();
    assert!(unknown.to_string().contains("variant index"), "{unknown}");
    assert!(matches!(to_vec(&1.5f64), Err(Error::Unsupported(_))));
    assert!(matches!(to_vec(&'x'), Err(Error::Unsupported(_))));
}

/// So that one value can be read after another, and something added at the end of a message.
#[test]
fn only_as_much_is_read_as_the_value_takes() {
    let two = [to_vec(&7u32).unwrap(), to_vec("next").unwrap()].concat();
    assert_eq!(from_slice::<u32>(&two).unwrap(), 7);
    let mut reader = two.as_slice();
    assert_eq!(from_reader::<u32>(&mut reader, 100).unwrap(), 7);
    assert_eq!(from_reader::<String>(&mut reader, 100).unwrap(), "next");
    assert!(reader.is_empty());
    let limited = from_reader::<String>(&two[4..], 11);
    assert!(matches!(limited, Err(Error::TooShort)));
}

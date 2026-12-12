//! Wire framing: 5-byte header (format byte + BE total length),
//! nippy payloads, optional zstd compression after negotiation.
//! See `doc/format/wire.md`.

use crate::error::{Error, ErrorKind, Result};
use datalevin_codec::nippy::{self, Limits, Value as NippyValue};
use std::io::{Read, Write};

pub const HEADER_SIZE: usize = 5;
pub const FORMAT_TRANSIT: u8 = 0x01;
pub const FORMAT_NIPPY: u8 = 0x02;
pub const FORMAT_MASK: u8 = 0x0F;
pub const FLAG_ZSTD: u8 = 0x10;
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;
pub const DEFAULT_COMPRESSION_THRESHOLD: usize = 8192;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;

/// Negotiated per-connection wire policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireOpts {
    pub compression: bool,
    pub compression_threshold: usize,
    pub compression_level: i32,
    pub max_message_size: usize,
}

impl Default for WireOpts {
    fn default() -> Self {
        Self {
            compression: false,
            compression_threshold: DEFAULT_COMPRESSION_THRESHOLD,
            compression_level: DEFAULT_COMPRESSION_LEVEL,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        }
    }
}

impl WireOpts {
    pub fn validate(&self) -> Result<()> {
        if self.max_message_size == 0
            || self.max_message_size > i32::MAX as usize - HEADER_SIZE
        {
            return Err(Error::new(
                ErrorKind::Protocol("invalid maximum wire message size".into()),
                "Invalid maximum wire message size",
            ));
        }
        Ok(())
    }
}

/// Peer capabilities advertised at connect (subset the client gates on).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Capabilities {
    pub compression: Vec<String>,
    pub compression_settings: bool,
    pub storage_read: bool,
    pub prepared_read: bool,
    pub prepared_update: bool,
    pub prepared_write: bool,
    pub prepared_query: bool,
    pub prepared_pull: bool,
    pub compression_threshold: Option<usize>,
    pub compression_level: Option<i32>,
}

impl Capabilities {
    pub fn supports_zstd(&self) -> bool {
        self.compression.iter().any(|c| c == "zstd")
    }
}

/// Negotiate local opts against peer capabilities (mirrors
/// `protocol.clj negotiate-wire-opts`).
pub fn negotiate(peer: &Capabilities, local: WireOpts) -> (WireOpts, Capabilities) {
    let mut negotiated = local;
    if negotiated.compression && !peer.supports_zstd() {
        negotiated.compression = false;
    }
    if peer.compression_settings {
        if let Some(t) = peer.compression_threshold {
            negotiated.compression_threshold = t;
        }
        if let Some(l) = peer.compression_level {
            negotiated.compression_level = l;
        }
    }
    (
        negotiated,
        Capabilities {
            prepared_pull: peer.prepared_pull
                && peer.prepared_read
                && peer.storage_read,
            ..peer.clone()
        },
    )
}

/// One decoded frame: format code + payload value (nippy tree).
pub struct Frame {
    pub value: NippyValue,
}

fn check_frame_size(total: usize, opts: &WireOpts) -> Result<()> {
    if total < HEADER_SIZE {
        return Err(Error::new(
            ErrorKind::Protocol("message corruption: length below header size".into()),
            "Message corruption: length is less than header size",
        ));
    }
    let payload = total - HEADER_SIZE;
    if payload > opts.max_message_size {
        return Err(Error::new(
            ErrorKind::MessageTooLarge {
                size: payload,
                max: opts.max_message_size,
            },
            "Wire message exceeds receive size limit",
        ));
    }
    Ok(())
}


/// Read one frame. Returns `None` on clean EOF at a frame boundary.
pub fn read_frame<R: Read>(reader: &mut R, opts: &WireOpts) -> Result<Option<Frame>> {
    let mut prefix = [0u8; HEADER_SIZE];
    match reader.read(&mut prefix[..1]) {
        Ok(0) => return Ok(None),
        Ok(_) => {}
        Err(e) => return Err(Error::from(e)),
    }
    reader.read_exact(&mut prefix[1..])?;
    let fmt = prefix[0];
    let format = fmt & FORMAT_MASK;
    let total = u32::from_be_bytes(prefix[1..].try_into().unwrap()) as usize;
    check_frame_size(total, &opts)?;
    if fmt & FLAG_ZSTD != 0 && !opts.compression {
        return Err(Error::new(
            ErrorKind::UnsupportedFeature {
                feature: "zstd wire compression (not negotiated)".into(),
            },
            "Received compressed wire message without negotiated support",
        ));
    }
    if format != FORMAT_NIPPY {
        return Err(match format {
            FORMAT_TRANSIT => Error::new(
                ErrorKind::UnsupportedFeature {
                    feature: "transit wire payload".into(),
                },
                "transit payloads are not implemented",
            ),
            other => Error::new(
                ErrorKind::Protocol(format!("unknown wire format {other}")),
                "Unknown wire message format",
            ),
        });
    }
    let payload_len = total - HEADER_SIZE;
    let mut bytes = Vec::with_capacity(payload_len);
    // SAFETY: read_exact fills every byte before we read them.
    unsafe { bytes.set_len(payload_len) };
    reader.read_exact(&mut bytes)?;
    let raw = if fmt & FLAG_ZSTD != 0 {
        decompress_zstd(&bytes, opts)?
    } else {
        bytes
    };
    let limits = Limits {
        max_bytes: opts.max_message_size,
        ..Limits::default()
    };
    let value = nippy::fast_thaw_with_limits(&raw, limits)
        .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
    Ok(Some(Frame { value }))
}

fn decompress_zstd(bytes: &[u8], opts: &WireOpts) -> Result<Vec<u8>> {
    use std::io::Read as _;
    let mut decoder =
        zstd::stream::read::Decoder::new(bytes).map_err(Error::from)?;
    let mut out = Vec::new();
    (&mut decoder)
        .take(opts.max_message_size as u64 + 1)
        .read_to_end(&mut out)?;
    if out.len() > opts.max_message_size {
        return Err(Error::new(
            ErrorKind::MessageTooLarge {
                size: out.len(),
                max: opts.max_message_size,
            },
            "Wire message exceeds receive size limit",
        ));
    }
    Ok(out)
}

/// Write one frame atomically (single buffer).
pub fn write_frame<W: Write>(
    writer: &mut W,
    value: &NippyValue,
    opts: &WireOpts,
) -> Result<()> {
    let raw = nippy::fast_freeze(value)
        .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
    let (fmt, payload) = if opts.compression && raw.len() >= opts.compression_threshold {
        match zstd::bulk::compress(&raw, opts.compression_level) {
            Ok(packed) if packed.len() < raw.len() => (FORMAT_NIPPY | FLAG_ZSTD, packed),
            _ => (FORMAT_NIPPY, raw),
        }
    } else {
        (FORMAT_NIPPY, raw)
    };
    let total = HEADER_SIZE + payload.len();
    let mut framed = Vec::with_capacity(total);
    framed.push(fmt);
    framed.extend_from_slice(&(total as u32).to_be_bytes());
    framed.extend_from_slice(&payload);
    writer.write_all(&framed)?;
    writer.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn roundtrip(value: NippyValue, opts: WireOpts) {
        let mut buf = Vec::new();
        write_frame(&mut buf, &value, &opts).unwrap();
        let frame = read_frame(&mut Cursor::new(buf), &opts)
            .unwrap()
            .expect("frame");
        assert_eq!(frame.value, value);
    }

    #[test]
    fn nippy_frames_round_trip() {
        let opts = WireOpts::default();
        roundtrip(NippyValue::Long(42), opts);
        roundtrip(
            NippyValue::Map(vec![(
                NippyValue::Keyword("type".into()),
                NippyValue::Keyword("q".into()),
            )]),
            opts,
        );
    }

    #[test]
    fn zstd_frames_round_trip_when_negotiated() {
        let opts = WireOpts {
            compression: true,
            compression_threshold: 0,
            ..WireOpts::default()
        };
        let big = NippyValue::Bytes(vec![7u8; 100_000]);
        roundtrip(big, opts);
    }

    #[test]
    fn oversized_and_short_frames_are_refused() {
        let opts = WireOpts {
            max_message_size: 16,
            ..WireOpts::default()
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &NippyValue::Bytes(vec![0u8; 64]), &opts).unwrap();
        match read_frame(&mut Cursor::new(buf), &opts) {
            Err(Error {
                kind: ErrorKind::MessageTooLarge { .. },
                ..
            }) => {}
            other => panic!("expected MessageTooLarge, got {other:?}"),
        }
        let mut short = Vec::new();
        short.push(2u8);
        short.extend_from_slice(&3u32.to_be_bytes());
        assert!(read_frame(&mut Cursor::new(short), &opts).is_err());
    }

    #[test]
    fn transit_frames_are_refused_by_name() {
        let opts = WireOpts::default();
        let mut buf = vec![FORMAT_TRANSIT];
        buf.extend_from_slice(&6u32.to_be_bytes());
        buf.push(0);
        match read_frame(&mut Cursor::new(buf), &opts) {
            Err(Error {
                kind: ErrorKind::UnsupportedFeature { feature },
                ..
            }) => assert!(feature.contains("transit"), "{feature}"),
            other => panic!("expected transit refusal, got {other:?}"),
        }
    }

    #[test]
    fn negotiation_downgrades_unadvertised_compression() {
        let peer = Capabilities {
            compression: vec![],
            ..Capabilities::default()
        };
        let local = WireOpts {
            compression: true,
            ..WireOpts::default()
        };
        let (negotiated, _) = negotiate(&peer, local);
        assert!(!negotiated.compression);
    }
}

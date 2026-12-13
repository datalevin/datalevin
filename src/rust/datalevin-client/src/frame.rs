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
    /// Advertise storage-read replies (`read-encode` `::stored-data`
    /// custom-type frames). Off until the Rust Nippy decoder knows
    /// that custom type; the server then answers with ordinary
    /// logical values on the same operations.
    pub storage_read: bool,
}

impl Default for WireOpts {
    fn default() -> Self {
        Self {
            compression: false,
            compression_threshold: DEFAULT_COMPRESSION_THRESHOLD,
            compression_level: DEFAULT_COMPRESSION_LEVEL,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            storage_read: false,
        }
    }
}

impl WireOpts {
    pub fn validate(&self) -> Result<()> {
        if self.max_message_size == 0 || self.max_message_size > i32::MAX as usize - HEADER_SIZE {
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

/// Local wire capabilities advertised to the peer (`local-wire-capabilities`).
pub fn local_capabilities(opts: &WireOpts) -> datalevin_codec::nippy::Value {
    use datalevin_codec::nippy::Value as N;
    let kw = |s: &str| N::Keyword(s.into());
    N::Map(vec![
        (
            kw("compression"),
            if opts.compression {
                N::Vector(vec![kw("zstd")])
            } else {
                N::Vector(vec![])
            },
        ),
        (kw("compression-settings?"), N::Bool(true)),
        (kw("storage-read?"), N::Bool(opts.storage_read)),
        (kw("prepared-read?"), N::Bool(true)),
        (kw("prepared-update?"), N::Bool(true)),
        (kw("prepared-write?"), N::Bool(true)),
        (kw("prepared-query?"), N::Bool(true)),
        (kw("prepared-pull?"), N::Bool(true)),
        (
            kw("compression-threshold"),
            N::Long(opts.compression_threshold as i64),
        ),
        (
            kw("compression-level"),
            N::Long(opts.compression_level as i64),
        ),
    ])
}

impl Capabilities {
    /// Parse a peer `:wire-capabilities` map.
    pub fn parse(value: &datalevin_codec::nippy::Value) -> Self {
        use datalevin_codec::nippy::Value as N;
        let field = |key: &str| crate::message::field(value, key);
        let truthy = |key: &str| matches!(field(key), Some(N::Bool(true)));
        let numbers = |key: &str| match field(key) {
            Some(N::Long(n)) => Some(*n),
            _ => None,
        };
        Self {
            compression: match field("compression") {
                Some(N::Vector(items)) => items
                    .iter()
                    .filter_map(|i| match i {
                        N::Keyword(k) => Some(k.to_string()),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            },
            compression_settings: truthy("compression-settings?"),
            storage_read: truthy("storage-read?"),
            prepared_read: truthy("prepared-read?"),
            prepared_update: truthy("prepared-update?"),
            prepared_write: truthy("prepared-write?"),
            prepared_query: truthy("prepared-query?"),
            prepared_pull: truthy("prepared-pull?"),
            compression_threshold: numbers("compression-threshold").map(|n| n as usize),
            compression_level: numbers("compression-level").map(|n| n as i32),
        }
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
            prepared_pull: peer.prepared_pull && peer.prepared_read && peer.storage_read,
            ..peer.clone()
        },
    )
}

/// One decoded frame: format code + payload value (nippy tree).
#[derive(Debug)]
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

/// Map socket I/O errors: a blocking read/write that exceeds its
/// SO timeout surfaces as TimedOut/WouldBlock and means the request
/// deadline expired mid-frame — a Timeout, not a transport failure.
fn client_io_error(e: std::io::Error) -> Error {
    if matches!(
        e.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        Error::new(
            ErrorKind::Timeout { phase: "request" },
            "Request deadline exceeded",
        )
    } else {
        Error::from(e)
    }
}

/// Read one frame. Returns `None` on clean EOF at a frame boundary.
pub fn read_frame<R: Read>(reader: &mut R, opts: &WireOpts) -> Result<Option<Frame>> {
    read_frame_inner(reader, opts).0
}

/// Like [`read_frame`], plus whether the stream is still aligned to
/// a frame boundary afterwards. Rejected frames whose bounded
/// payload was drained (unsupported format, unnegotiated zstd) stay
/// aligned; oversized/corrupt lengths and mid-frame I/O failures do
/// not — callers must discard such connections instead of pooling
/// them, or the unread payload bytes are parsed as the next header.
pub fn read_frame_aligned<R: Read>(
    reader: &mut R,
    opts: &WireOpts,
) -> (Result<Option<Frame>>, bool) {
    read_frame_inner(reader, opts)
}

fn drain_payload<R: Read>(reader: &mut R, payload_len: usize) -> bool {
    // Bounded by the already-validated size check (payload <= max).
    let mut limited = reader.take(payload_len as u64);
    std::io::copy(&mut limited, &mut std::io::sink())
        .map(|n| n as usize == payload_len)
        .unwrap_or(false)
}

fn read_frame_inner<R: Read>(reader: &mut R, opts: &WireOpts) -> (Result<Option<Frame>>, bool) {
    let mut prefix = [0u8; HEADER_SIZE];
    match reader.read(&mut prefix[..1]) {
        Ok(0) => return (Ok(None), true),
        Ok(_) => {}
        Err(e) => return (Err(client_io_error(e)), false),
    }
    if let Err(e) = reader.read_exact(&mut prefix[1..]).map_err(client_io_error) {
        return (Err(e), false);
    }
    let fmt = prefix[0];
    let format = fmt & FORMAT_MASK;
    let total = u32::from_be_bytes(prefix[1..].try_into().unwrap()) as usize;
    if let Err(e) = check_frame_size(total, opts) {
        // Length untrusted or payload over the limit: never drain
        // an unbounded claim; alignment is lost.
        return (Err(e), false);
    }
    let payload_len = total - HEADER_SIZE;
    if fmt & FLAG_ZSTD != 0 && !opts.compression {
        let aligned = drain_payload(reader, payload_len);
        return (
            Err(Error::new(
                ErrorKind::UnsupportedFeature {
                    feature: "zstd wire compression (not negotiated)".into(),
                },
                "Received compressed wire message without negotiated support",
            )),
            aligned,
        );
    }
    if format != FORMAT_NIPPY {
        let aligned = drain_payload(reader, payload_len);
        return (
            Err(match format {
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
            }),
            aligned,
        );
    }
    let mut bytes = vec![0u8; payload_len];
    if let Err(e) = reader.read_exact(&mut bytes).map_err(client_io_error) {
        return (Err(e), false);
    }
    // Payload fully consumed: decode failures keep alignment.
    let raw = match if fmt & FLAG_ZSTD != 0 {
        decompress_zstd(&bytes, opts)
    } else {
        Ok(bytes)
    } {
        Ok(raw) => raw,
        Err(e) => return (Err(e), true),
    };
    let limits = Limits {
        max_bytes: opts.max_message_size,
        ..Limits::default()
    };
    let value = match nippy::fast_thaw_with_limits(&raw, limits) {
        Ok(v) => v,
        Err(e) => {
            return (
                Err(Error::new(
                    ErrorKind::Protocol(e.to_string()),
                    e.to_string(),
                )),
                true,
            );
        }
    };
    (Ok(Some(Frame { value })), true)
}

/// Wire zstd payloads are `4-byte BE uncompressed length ++ zstd
/// frame` (Java `WireCompression.compress`); validate the declared
/// length before allocating the output.
fn decompress_zstd(bytes: &[u8], opts: &WireOpts) -> Result<Vec<u8>> {
    use std::io::Read as _;
    let protocol = |m: String| Error::new(ErrorKind::Protocol(m.clone()), m);
    if bytes.len() < 4 {
        return Err(protocol("Wire message missing uncompressed length".into()));
    }
    let expected = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    if expected > opts.max_message_size {
        return Err(Error::new(
            ErrorKind::MessageTooLarge {
                size: expected,
                max: opts.max_message_size,
            },
            "Wire message exceeds receive size limit",
        ));
    }
    let mut decoder = zstd::stream::read::Decoder::new(&bytes[4..])
        .map_err(|e| protocol(format!("Invalid zstd wire frame: {e}")))?;
    let mut out = Vec::new();
    (&mut decoder)
        .take(expected as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| protocol(format!("Invalid zstd wire frame: {e}")))?;
    if out.len() != expected {
        return Err(protocol(format!(
            "Zstd wire frame length mismatch: declared {expected}, decoded {}",
            out.len()
        )));
    }
    Ok(out)
}

/// Write one frame atomically (single buffer).
pub fn write_frame<W: Write>(writer: &mut W, value: &NippyValue, opts: &WireOpts) -> Result<()> {
    let raw = nippy::fast_freeze(value)
        .map_err(|e| Error::new(ErrorKind::Protocol(e.to_string()), e.to_string()))?;
    let (fmt, payload) = if opts.compression && raw.len() >= opts.compression_threshold {
        match zstd::bulk::compress(&raw, opts.compression_level) {
            // +4 for the BE uncompressed-length prefix the JVM
            // decompressor expects (and checks before decoding).
            Ok(packed) if packed.len() + 4 < raw.len() => {
                let mut framed = Vec::with_capacity(packed.len() + 4);
                framed.extend_from_slice(&(raw.len() as u32).to_be_bytes());
                framed.extend_from_slice(&packed);
                (FORMAT_NIPPY | FLAG_ZSTD, framed)
            }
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
    writer.write_all(&framed).map_err(client_io_error)?;
    writer.flush().map_err(client_io_error)?;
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
    fn zstd_payload_carries_be_length_prefix_and_frame_magic() {
        // JVM WireCompression format: 4-byte BE uncompressed length
        // followed by a standard zstd frame.
        let opts = WireOpts {
            compression: true,
            compression_threshold: 0,
            ..WireOpts::default()
        };
        let value = NippyValue::Bytes(vec![7u8; 100_000]);
        let mut buf = Vec::new();
        write_frame(&mut buf, &value, &opts).unwrap();
        assert_eq!(buf[0] & FLAG_ZSTD, FLAG_ZSTD);
        let raw_len = {
            let mut probe = Vec::new();
            write_frame(
                &mut probe,
                &value,
                &WireOpts {
                    compression: false,
                    ..WireOpts::default()
                },
            )
            .unwrap();
            probe.len() - HEADER_SIZE
        };
        assert_eq!(
            u32::from_be_bytes(buf[HEADER_SIZE..HEADER_SIZE + 4].try_into().unwrap()),
            raw_len as u32
        );
        assert_eq!(
            &buf[HEADER_SIZE + 4..HEADER_SIZE + 8],
            &[0x28, 0xb5, 0x2f, 0xfd],
            "standard zstd frame magic"
        );
        // A payload without the prefix is refused, not misdecoded.
        let packed_only = zstd::bulk::compress(b"hello world hello world", 3).unwrap();
        let total = (HEADER_SIZE + packed_only.len()) as u32;
        let mut bad = vec![FORMAT_NIPPY | FLAG_ZSTD];
        bad.extend_from_slice(&total.to_be_bytes());
        bad.extend_from_slice(&packed_only);
        assert!(read_frame(&mut Cursor::new(bad), &opts).is_err());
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

#[cfg(test)]
mod alignment_tests {
    use super::*;
    use std::io::Cursor;

    fn transit_frame(payload: &[u8]) -> Vec<u8> {
        let mut buf = vec![FORMAT_TRANSIT];
        buf.extend_from_slice(&((HEADER_SIZE + payload.len()) as u32).to_be_bytes());
        buf.extend_from_slice(payload);
        buf
    }

    #[test]
    fn rejected_transit_payload_is_drained_and_next_frame_is_intact() {
        let opts = WireOpts::default();
        let mut buf = transit_frame(b"junk-payload");
        write_frame(&mut buf, &NippyValue::Long(42), &opts).unwrap();
        let mut cursor = Cursor::new(buf);
        let (result, aligned) = read_frame_aligned(&mut cursor, &opts);
        assert!(aligned, "bounded rejected payload must be drained");
        match result {
            Err(Error {
                kind: ErrorKind::UnsupportedFeature { feature },
                ..
            }) => assert!(feature.contains("transit"), "{feature}"),
            other => panic!("expected transit refusal, got {other:?}"),
        }
        let next = read_frame(&mut cursor, &opts).unwrap().expect("next frame");
        assert_eq!(next.value, NippyValue::Long(42));
    }

    #[test]
    fn oversized_frame_reports_misaligned_without_draining() {
        let opts = WireOpts {
            max_message_size: 16,
            ..WireOpts::default()
        };
        let mut buf = vec![FORMAT_NIPPY];
        buf.extend_from_slice(&1005u32.to_be_bytes());
        buf.extend_from_slice(&vec![0u8; 1000]);
        let (result, aligned) = read_frame_aligned(&mut Cursor::new(buf), &opts);
        assert!(!aligned, "oversized payload must not be drained");
        assert!(matches!(
            result,
            Err(Error {
                kind: ErrorKind::MessageTooLarge { .. },
                ..
            })
        ));
    }
}

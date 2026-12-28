//! Sans-IO peer handshake messages, canonical transcript signing, and bounded
//! frame chunking/reassembly for `/_autobus/peer`.

use std::collections::HashMap;
use std::fmt;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::id::{ClusterId, GenerationId, NodeId, NodeKey, Slot};
use autobus_core::peer::{
    ENVELOPE_RESERVE, FRAME_BYTES, LinkClass, MAX_CHUNKED, MAX_UNCHUNKED, PeerId, PeerMessage,
};
use autobus_core::wire::SeedRequest;
use autobus_core::{codec_enum, codec_struct};
use bytes::Bytes;

/// Minimum wire protocol version supported by this build.
pub const WIRE_VERSION_MIN: u16 = 10;
/// Maximum wire protocol version supported by this build.
pub const WIRE_VERSION_MAX: u16 = 10;
/// Local capability flags advertised during peer handshakes.
pub const LOCAL_CAPABILITIES: u64 = 0;

/// Maximum byte length accepted for `dialed_url` in any unauthenticated
/// handshake, probe, or join hello before signing or catch-up.
pub const MAX_DIALED_URL_BYTES: usize = 2048;

/// Maximum binary WebSocket frame length accepted during any unauthenticated
/// peer handshake or probe exchange.
pub const MAX_HANDSHAKE_FRAME_BYTES: usize = 16 * 1024;

/// Domain separation tag for peer link handshake transcripts.
const LINK_TRANSCRIPT_DOMAIN: &[u8] = b"autobus-peer-v1\0";
/// Domain separation tag for peer identity probe transcripts.
const PROBE_TRANSCRIPT_DOMAIN: &[u8] = b"autobus-probe-v1\0";
/// Domain separation tag for pre-admission join transcripts.
const JOIN_TRANSCRIPT_DOMAIN: &[u8] = b"autobus-join-v1\0";
/// Domain separation tag for signed `NodeRemoved` handshake refusals.
const NODE_REMOVED_TRANSCRIPT_DOMAIN: &[u8] = b"autobus-peer-removed-v1\0";

/// Maximum body bytes placed inside one `ChunkStart` or `ChunkData` frame.
/// Leaves `ENVELOPE_RESERVE` bytes for the frame envelope so every WebSocket
/// binary message stays strictly within `FRAME_BYTES`.
pub const MAX_CHUNK_BODY: usize = FRAME_BYTES - ENVELOPE_RESERVE;

/// Maximum concurrent in-flight chunked reassemblies per data/bulk link.
const MAX_CONCURRENT_REASSEMBLIES: usize = 2;

/// Role of a participant in the peer handshake transcript.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandshakeRole {
    /// Initiated the WebSocket connection.
    Dialer = 0,
    /// Accepted the WebSocket connection on `/_autobus/peer`.
    Acceptor = 1,
}

/// First message sent on `/_autobus/peer` selecting the connection mode.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectHello {
    /// Authenticated inter-node link (`Control`, `Data`, or `Bulk`).
    Link(ClientHello),
    /// Fresh-connection identity probe (dial-back, duplicate-boot check, or
    /// fresh TLS reachability check).
    Probe(ProbeHello),
    /// Pre-admission join link opened by a new node to a seed.
    Join(JoinHello),
}

codec_enum!(ConnectHello {
    0 => Link(hello),
    1 => Probe(probe),
    2 => Join(join),
});

impl ConnectHello {
    /// Decodes the opening `/_autobus/peer` message.
    ///
    /// `ClientHello` and `JoinHello` carry version ranges so a newer peer may
    /// append fields after the ones version 1 knows; trailing bytes on those
    /// two variants are left alone so version negotiation still runs and
    /// either agrees on a shared version or returns `IncompatibleVersion`.
    /// `ProbeHello` has no version and continues to reject trailing bytes.
    pub fn decode_hello(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut reader = Reader::new(bytes);
        let hello = Self::decode(&mut reader)?;
        if matches!(hello, Self::Probe(_)) {
            reader.finish()?;
        }
        Ok(hello)
    }
}

/// Join handshake step 1 (Joiner -> Seed): introduces an unadmitted node key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinHello {
    /// Lowest wire version supported by the joiner.
    pub min_version: u16,
    /// Highest wire version supported by the joiner.
    pub max_version: u16,
    /// Joiner's Ed25519 public key (not yet pinned in the registry).
    pub key: NodeKey,
    /// Fresh 32-byte random nonce chosen by the joiner.
    pub nonce: [u8; 32],
    /// Exact URL the joiner dialed.
    pub dialed_url: String,
}

codec_struct!(JoinHello {
    min_version,
    max_version,
    key,
    nonce,
    dialed_url,
});

/// Join handshake step 2 (Seed -> Joiner): proves the seed's identity and
/// cluster ID before the joiner reveals its token secret.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinServerHello {
    /// Proceed with step 3 ([`JoinSubmit`]).
    Challenge {
        /// Negotiated wire protocol version.
        version: u16,
        /// Logical cluster ID of the seed.
        cluster_id: ClusterId,
        /// Seed's Ed25519 public key.
        seed_key: NodeKey,
        /// Fresh 32-byte random nonce chosen by the seed.
        nonce: [u8; 32],
        /// Seed's Ed25519 signature over [`build_join_challenge_transcript`].
        signature: [u8; 64],
    },
    /// Reject the join handshake before token submission.
    Reject(HandshakeReject),
}

codec_enum!(JoinServerHello {
    0 => Challenge { version, cluster_id, seed_key, nonce, signature },
    1 => Reject(reject),
});

/// Join handshake step 3 (Node -> Seed): delivers the [`SeedRequest`] (`Join`
/// or `Rebind`) bound to the requesting node's Ed25519 signature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinSubmit {
    /// Join or rebind request payload.
    pub request: SeedRequest,
    /// Requesting node's Ed25519 signature over [`build_join_submit_transcript`].
    pub signature: [u8; 64],
}

codec_struct!(JoinSubmit { request, signature });

/// Builds the canonical transcript signed by the seed in [`JoinServerHello::Challenge`].
#[allow(clippy::too_many_arguments)]
pub fn build_join_challenge_transcript(
    cluster_id: ClusterId,
    version: u16,
    joiner_key: NodeKey,
    seed_key: NodeKey,
    joiner_nonce: &[u8; 32],
    seed_nonce: &[u8; 32],
    dialed_url: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(192 + dialed_url.len());
    out.extend_from_slice(JOIN_TRANSCRIPT_DOMAIN);
    cluster_id.encode(&mut out);
    version.encode(&mut out);
    joiner_key.encode(&mut out);
    seed_key.encode(&mut out);
    joiner_nonce.encode(&mut out);
    seed_nonce.encode(&mut out);
    dialed_url.to_owned().encode(&mut out);
    (HandshakeRole::Acceptor as u8).encode(&mut out);
    out
}

/// Builds the canonical transcript signed by the requesting node in
/// [`JoinSubmit`], cryptographically binding both the [`SeedRequest`] kind and
/// every field of `request` to the node's key and both nonces.
#[allow(clippy::too_many_arguments)]
pub fn build_join_submit_transcript(
    cluster_id: ClusterId,
    version: u16,
    joiner_key: NodeKey,
    seed_key: NodeKey,
    joiner_nonce: &[u8; 32],
    seed_nonce: &[u8; 32],
    dialed_url: &str,
    request: &SeedRequest,
) -> Vec<u8> {
    let req_bytes = request.to_bytes();
    let mut out = Vec::with_capacity(192 + dialed_url.len() + req_bytes.len());
    out.extend_from_slice(JOIN_TRANSCRIPT_DOMAIN);
    cluster_id.encode(&mut out);
    version.encode(&mut out);
    joiner_key.encode(&mut out);
    seed_key.encode(&mut out);
    joiner_nonce.encode(&mut out);
    seed_nonce.encode(&mut out);
    dialed_url.to_owned().encode(&mut out);
    out.extend_from_slice(&req_bytes);
    (HandshakeRole::Dialer as u8).encode(&mut out);
    out
}

/// Identity probe challenge sent on `/_autobus/peer`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProbeHello {
    /// Fresh 32-byte random challenge chosen by the prober.
    pub nonce: [u8; 32],
    /// Exact URL the prober dialed.
    pub dialed_url: String,
}

codec_struct!(ProbeHello { nonce, dialed_url });

/// Signed identity probe reply returned by the listener at `/_autobus/peer`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProbeReply {
    /// Ed25519 public key of the answering process.
    pub key: NodeKey,
    /// Answering node's [`PeerId`], or `None` if not yet admitted (for example,
    /// during `join` dial-back).
    pub peer: Option<PeerId>,
    /// Ed25519 signature by `key` over [`build_probe_transcript`].
    pub signature: [u8; 64],
}

codec_struct!(ProbeReply {
    key,
    peer,
    signature,
});

/// Builds the canonical domain-separated transcript signed by a listener
/// answering a [`ProbeHello`].
pub fn build_probe_transcript(
    nonce: &[u8; 32],
    dialed_url: &str,
    key: NodeKey,
    peer: Option<PeerId>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128 + dialed_url.len());
    out.extend_from_slice(PROBE_TRANSCRIPT_DOMAIN);
    nonce.encode(&mut out);
    dialed_url.to_owned().encode(&mut out);
    key.encode(&mut out);
    peer.encode(&mut out);
    out
}

/// Handshake step 1 (Dialer -> Acceptor).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientHello {
    /// Lowest wire version the dialer supports.
    pub min_version: u16,
    /// Highest wire version the dialer supports.
    pub max_version: u16,
    /// Capability bitmask offered by the dialer.
    pub capabilities: u64,
    /// Logical cluster identifier.
    pub cluster_id: ClusterId,
    /// Active recovery generation of the dialer.
    pub recovery_generation: GenerationId,
    /// Dialer's permanent node identifier.
    pub node: NodeId,
    /// Dialer's current boot slot, or `None` while booting.
    pub boot_slot: Option<Slot>,
    /// Fresh 32-byte random nonce chosen by the dialer.
    pub nonce: [u8; 32],
    /// Exact URL the dialer connected to.
    pub dialed_url: String,
    /// Connection class (`Control`, `Data`, or `Bulk`).
    pub class: LinkClass,
    /// Highest registry slot applied by the dialer.
    pub registry_slot: Slot,
}

codec_struct!(ClientHello {
    min_version,
    max_version,
    capabilities,
    cluster_id,
    recovery_generation,
    node,
    boot_slot,
    nonce,
    dialed_url,
    class,
    registry_slot,
});

/// Handshake step 2 (Acceptor -> Dialer).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerHello {
    /// Negotiated wire version.
    pub version: u16,
    /// Negotiated capability bitmask.
    pub capabilities: u64,
    /// Active recovery generation of the acceptor.
    pub recovery_generation: GenerationId,
    /// Acceptor's permanent node identifier.
    pub node: NodeId,
    /// Acceptor's current boot slot, or `None` while booting.
    pub boot_slot: Option<Slot>,
    /// Fresh 32-byte random nonce chosen by the acceptor.
    pub nonce: [u8; 32],
    /// Highest registry slot applied by the acceptor.
    pub registry_slot: Slot,
    /// Acceptor's Ed25519 signature over the canonical transcript.
    pub signature: [u8; 64],
}

codec_struct!(ServerHello {
    version,
    capabilities,
    recovery_generation,
    node,
    boot_slot,
    nonce,
    registry_slot,
    signature,
});

/// Handshake step 3 (Dialer -> Acceptor).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientAuth {
    /// Dialer's Ed25519 signature over the canonical transcript.
    pub signature: [u8; 64],
}

codec_struct!(ClientAuth { signature });

/// Structured reason an acceptor or dialer refused a peer handshake.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandshakeReject {
    /// Cluster IDs do not match.
    ClusterMismatch,
    /// Recovery generations do not match; names both values per design.
    GenerationMismatch {
        /// Acceptor's active recovery generation.
        local: GenerationId,
        /// Remote peer's active recovery generation.
        remote: GenerationId,
    },
    /// Wire protocol version ranges do not overlap.
    IncompatibleVersion {
        /// Acceptor's minimum supported wire version.
        local_min: u16,
        /// Acceptor's maximum supported wire version.
        local_max: u16,
    },
    /// Node is absent from the registry even after catch-up.
    UnknownNode,
    /// Node is blocked by an operator.
    NodeBlocked,
    /// Node was permanently removed from the cluster.
    ///
    /// Signed by the acceptor over [`build_node_removed_transcript`] so the
    /// dialer verifies the refusal against the acceptor's pinned key before
    /// acting on it.
    NodeRemoved {
        /// Registry slot at which the node changed to `Removed`
        /// (`NodeView::changed`).
        slot: Slot,
        /// Acceptor's Ed25519 signature over [`build_node_removed_transcript`].
        signature: [u8; 64],
    },
    /// Peer's or local node's boot incarnation is permanently banned.
    BootBanned,
    /// Peer presented a boot slot older than the registry's current boot.
    StaleBoot {
        /// The node's current boot slot in the registry.
        current: Slot,
    },
    /// A node without a boot slot attempted a class not allowed before boot.
    ClassNotAllowedBeforeBoot,
    /// Node signature did not verify against its pinned key.
    BadSignature,
    /// Malformed handshake frame or unexpected peer identity.
    Protocol(String),
}

codec_enum!(HandshakeReject {
    0 => ClusterMismatch,
    1 => GenerationMismatch { local, remote },
    2 => IncompatibleVersion { local_min, local_max },
    3 => UnknownNode,
    4 => NodeBlocked,
    5 => StaleBoot { current },
    6 => ClassNotAllowedBeforeBoot,
    7 => BadSignature,
    8 => Protocol(detail),
    9 => NodeRemoved { slot, signature },
    10 => BootBanned,
});

impl fmt::Display for HandshakeReject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClusterMismatch => f.write_str("cluster id mismatch"),
            Self::GenerationMismatch { local, remote } => write!(
                f,
                "recovery generation mismatch: local={local}, remote={remote}"
            ),
            Self::IncompatibleVersion {
                local_min,
                local_max,
            } => write!(
                f,
                "incompatible wire protocol version (supported {local_min}..={local_max})"
            ),
            Self::UnknownNode => f.write_str("unknown node id"),
            Self::NodeBlocked => f.write_str("an operator blocked this node"),
            Self::NodeRemoved { slot, .. } => write!(
                f,
                "an operator removed this node from the cluster (slot {slot})"
            ),
            Self::BootBanned => f.write_str("this boot incarnation is banned"),
            Self::StaleBoot { current } => {
                write!(
                    f,
                    "the refused node has a later start on record, in slot {current}: either an old \
                     process of it still runs, or one of the two nodes was set back to an old copy"
                )
            }
            Self::ClassNotAllowedBeforeBoot => f.write_str("link class is not allowed before boot"),
            Self::BadSignature => f.write_str("invalid node signature"),
            Self::Protocol(detail) => write!(f, "handshake protocol error: {detail}"),
        }
    }
}

/// Acceptor response to step 1 (`ClientHello`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServerHandshakeMsg {
    /// Proceed with step 2 (`ServerHello`).
    Hello(Box<ServerHello>),
    /// Reject the handshake immediately.
    Reject(HandshakeReject),
}

codec_enum!(ServerHandshakeMsg {
    0 => Hello(hello),
    1 => Reject(reject),
});

/// Acceptor confirmation after verifying step 3 (`ClientAuth`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServerAuthAck {
    /// Handshake succeeded; data frames may flow.
    Ok,
    /// Handshake failed; connection will close.
    Reject(HandshakeReject),
}

codec_enum!(ServerAuthAck {
    0 => Ok,
    1 => Reject(reject),
});

/// Negotiates the highest mutually supported wire version in the overlapping
/// range, or returns `None` when ranges are disjoint.
pub fn negotiate_version(
    local_min: u16,
    local_max: u16,
    remote_min: u16,
    remote_max: u16,
) -> Option<u16> {
    if local_min > local_max || remote_min > remote_max {
        return None;
    }
    let lo = local_min.max(remote_min);
    let hi = local_max.min(remote_max);
    if lo <= hi { Some(hi) } else { None }
}

/// Parameters hashed/signed in the canonical peer handshake transcript.
pub struct TranscriptInput<'a> {
    /// Logical cluster ID.
    pub cluster_id: ClusterId,
    /// Shared recovery generation.
    pub recovery_generation: GenerationId,
    /// Negotiated wire protocol version.
    pub version: u16,
    /// Negotiated capability flags.
    pub capabilities: u64,
    /// Dialer's node ID.
    pub dialer_node: NodeId,
    /// Acceptor's node ID.
    pub acceptor_node: NodeId,
    /// Dialer's boot slot.
    pub dialer_boot: Option<Slot>,
    /// Acceptor's boot slot.
    pub acceptor_boot: Option<Slot>,
    /// Dialer's 32-byte nonce.
    pub dialer_nonce: &'a [u8; 32],
    /// Acceptor's 32-byte nonce.
    pub acceptor_nonce: &'a [u8; 32],
    /// URL the dialer connected to.
    pub dialed_url: &'a str,
    /// Link class.
    pub class: LinkClass,
    /// Dialer's applied registry slot.
    pub dialer_slot: Slot,
    /// Acceptor's applied registry slot.
    pub acceptor_slot: Slot,
    /// Role of the signer (`Dialer` or `Acceptor`).
    pub role: HandshakeRole,
}

/// Builds the exact domain-separated byte transcript signed by each peer's
/// Ed25519 node key.
pub fn build_link_transcript(input: &TranscriptInput<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + input.dialed_url.len());
    out.extend_from_slice(LINK_TRANSCRIPT_DOMAIN);
    input.cluster_id.encode(&mut out);
    input.recovery_generation.encode(&mut out);
    input.version.encode(&mut out);
    input.capabilities.encode(&mut out);
    input.dialer_node.encode(&mut out);
    input.acceptor_node.encode(&mut out);
    input.dialer_boot.encode(&mut out);
    input.acceptor_boot.encode(&mut out);
    input.dialer_nonce.encode(&mut out);
    input.acceptor_nonce.encode(&mut out);
    input.dialed_url.to_owned().encode(&mut out);
    input.class.encode(&mut out);
    input.dialer_slot.encode(&mut out);
    input.acceptor_slot.encode(&mut out);
    (input.role as u8).encode(&mut out);
    out
}

/// Parameters signed by the acceptor when refusing a removed peer with
/// [`HandshakeReject::NodeRemoved`].
pub struct NodeRemovedTranscriptInput<'a> {
    /// Logical cluster ID.
    pub cluster_id: ClusterId,
    /// Shared active recovery generation.
    pub recovery_generation: GenerationId,
    /// Removed dialer's permanent node ID.
    pub dialer_node: NodeId,
    /// Signing acceptor's permanent node ID.
    pub acceptor_node: NodeId,
    /// Fresh 32-byte nonce sent by the dialer in `ClientHello`.
    pub dialer_nonce: &'a [u8; 32],
    /// Registry slot at which the dialer changed to `Removed`
    /// (`NodeView::changed`).
    pub removed_slot: Slot,
}

/// Builds the domain-separated canonical transcript signed by an acceptor's
/// Ed25519 node key when refusing a removed dialer with
/// [`HandshakeReject::NodeRemoved`].
pub fn build_node_removed_transcript(input: &NodeRemovedTranscriptInput<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(NODE_REMOVED_TRANSCRIPT_DOMAIN);
    input.cluster_id.encode(&mut out);
    input.recovery_generation.encode(&mut out);
    input.dialer_node.encode(&mut out);
    input.acceptor_node.encode(&mut out);
    input.dialer_nonce.encode(&mut out);
    input.removed_slot.encode(&mut out);
    out
}

/// One framed message inside a single binary WebSocket message (`<= FRAME_BYTES`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerFrame {
    /// Complete encoded [`PeerMessage`] fitting within `MAX_UNCHUNKED`.
    Single(Bytes),
    /// First chunk of a multi-frame encoded [`PeerMessage`] (`Data` or `Bulk`).
    ChunkStart {
        /// Stream identifier unique among concurrent chunked transfers on this link.
        stream_id: u32,
        /// Exact total byte length of the encoded [`PeerMessage`].
        total_len: u32,
        /// First payload slice.
        data: Bytes,
    },
    /// Continuation or final chunk of an active chunked transfer.
    ChunkData {
        /// Stream identifier matching an earlier `ChunkStart`.
        stream_id: u32,
        /// Strictly increasing 1-based sequence number (`1, 2, ...`).
        seq: u32,
        /// True on the final chunk completing `total_len`.
        is_last: bool,
        /// Next payload slice.
        data: Bytes,
    },
    /// Application-level keepalive probe.
    Ping {
        /// Echoed in [`PeerFrame::Pong`].
        seq: u64,
    },
    /// Application-level keepalive response.
    Pong {
        /// Sequence number from the corresponding [`PeerFrame::Ping`].
        seq: u64,
    },
}

codec_enum!(PeerFrame {
    0 => Single(payload),
    1 => ChunkStart { stream_id, total_len, data },
    2 => ChunkData { stream_id, seq, is_last, data },
    3 => Ping { seq },
    4 => Pong { seq },
});

/// Failure encoding a [`PeerMessage`] into link frames.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameTooLarge {
    /// Encoded message length in bytes.
    pub len: usize,
    /// Maximum allowed length for the target [`LinkClass`].
    pub limit: usize,
}

/// Encodes `message` into one or more binary WebSocket payloads, each guaranteed
/// to be at most [`FRAME_BYTES`]. Control links never chunk and reject messages
/// exceeding [`MAX_UNCHUNKED`].
pub fn encode_message_frames(
    class: LinkClass,
    message: &PeerMessage,
    next_stream_id: &mut u32,
) -> Result<Vec<Bytes>, FrameTooLarge> {
    let raw = message.to_bytes();
    let limit = class.max_message();
    if raw.len() > limit {
        return Err(FrameTooLarge {
            len: raw.len(),
            limit,
        });
    }
    if raw.len() <= MAX_UNCHUNKED {
        let frame = PeerFrame::Single(Bytes::from(raw)).to_bytes();
        debug_assert!(frame.len() <= FRAME_BYTES);
        return Ok(vec![Bytes::from(frame)]);
    }

    // Only Data and Bulk can exceed MAX_UNCHUNKED because Control.max_message() == MAX_UNCHUNKED.
    let raw = Bytes::from(raw);
    let total_len = u32::try_from(raw.len()).expect("MAX_CHUNKED fits in u32");
    let stream_id = *next_stream_id;
    *next_stream_id = next_stream_id.wrapping_add(1);

    let mut frames = Vec::with_capacity(raw.len().div_ceil(MAX_CHUNK_BODY));
    let first_end = MAX_CHUNK_BODY.min(raw.len());
    let start_frame = PeerFrame::ChunkStart {
        stream_id,
        total_len,
        data: raw.slice(..first_end),
    }
    .to_bytes();
    debug_assert!(start_frame.len() <= FRAME_BYTES);
    frames.push(Bytes::from(start_frame));

    let mut offset = first_end;
    let mut seq: u32 = 1;
    while offset < raw.len() {
        let next_end = (offset + MAX_CHUNK_BODY).min(raw.len());
        let is_last = next_end == raw.len();
        let data_frame = PeerFrame::ChunkData {
            stream_id,
            seq,
            is_last,
            data: raw.slice(offset..next_end),
        }
        .to_bytes();
        debug_assert!(data_frame.len() <= FRAME_BYTES);
        frames.push(Bytes::from(data_frame));
        offset = next_end;
        seq += 1;
    }

    Ok(frames)
}

/// Errors raised while decoding or reassembling incoming peer frames.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FrameError {
    /// Incoming WebSocket message exceeded [`FRAME_BYTES`].
    OversizedFrame(usize),
    /// Frame failed codec decoding.
    Codec(DecodeError),
    /// Chunking attempted on a [`LinkClass::Control`] link.
    ChunkOnControlLink,
    /// Chunked message exceeded class size limit or had invalid bounds.
    InvalidChunkBounds,
    /// Too many concurrent partial reassemblies on one link.
    TooManyReassemblies,
    /// Duplicate, unknown, or out-of-order chunk stream/sequence.
    InvalidChunkSequence,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OversizedFrame(n) => {
                write!(f, "peer frame {n} bytes exceeds {FRAME_BYTES}-byte limit")
            }
            Self::Codec(err) => write!(f, "peer frame decode error: {err}"),
            Self::ChunkOnControlLink => f.write_str("chunked frame forbidden on control link"),
            Self::InvalidChunkBounds => f.write_str("invalid chunked message length or bounds"),
            Self::TooManyReassemblies => f.write_str("too many concurrent chunked reassemblies"),
            Self::InvalidChunkSequence => f.write_str("invalid or out-of-order chunk sequence"),
        }
    }
}

/// Result of feeding one decoded binary WebSocket payload into [`FrameDecoder`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DecodedFrame {
    /// Complete [`PeerMessage`] ready for delivery.
    Message(PeerMessage),
    /// Partial chunk buffered; awaiting remaining chunks.
    Partial,
    /// Keepalive ping requiring a matching pong.
    Ping(u64),
    /// Keepalive pong.
    Pong(u64),
}

struct PartialStream {
    total_len: usize,
    next_seq: u32,
    buf: Vec<u8>,
}

/// Bounded sans-IO decoder and chunk reassembler for one peer link.
pub struct FrameDecoder {
    class: LinkClass,
    partials: HashMap<u32, PartialStream>,
    active_bytes: usize,
    max_active_bytes: usize,
}

impl FrameDecoder {
    /// Creates a new decoder for `class`.
    pub fn new(class: LinkClass) -> Self {
        Self {
            class,
            partials: HashMap::new(),
            active_bytes: 0,
            max_active_bytes: MAX_CONCURRENT_REASSEMBLIES * MAX_CHUNKED,
        }
    }

    /// Processes one binary WebSocket message payload.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<DecodedFrame, FrameError> {
        if bytes.len() > FRAME_BYTES {
            return Err(FrameError::OversizedFrame(bytes.len()));
        }
        let frame = PeerFrame::from_slice(bytes).map_err(FrameError::Codec)?;
        match frame {
            PeerFrame::Ping { seq } => Ok(DecodedFrame::Ping(seq)),
            PeerFrame::Pong { seq } => Ok(DecodedFrame::Pong(seq)),
            PeerFrame::Single(payload) => {
                if payload.len() > MAX_UNCHUNKED {
                    return Err(FrameError::InvalidChunkBounds);
                }
                let msg = PeerMessage::from_slice(&payload).map_err(FrameError::Codec)?;
                Ok(DecodedFrame::Message(msg))
            }
            PeerFrame::ChunkStart {
                stream_id,
                total_len,
                data,
            } => {
                if self.class == LinkClass::Control {
                    return Err(FrameError::ChunkOnControlLink);
                }
                let total = total_len as usize;
                if total <= MAX_UNCHUNKED
                    || total > self.class.max_message()
                    || data.is_empty()
                    || data.len() >= total
                {
                    return Err(FrameError::InvalidChunkBounds);
                }
                if self.partials.contains_key(&stream_id) {
                    return Err(FrameError::InvalidChunkSequence);
                }
                if self.partials.len() >= MAX_CONCURRENT_REASSEMBLIES
                    || self.active_bytes.saturating_add(total) > self.max_active_bytes
                {
                    return Err(FrameError::TooManyReassemblies);
                }
                let mut buf = Vec::with_capacity(total);
                buf.extend_from_slice(&data);
                self.active_bytes += total;
                self.partials.insert(
                    stream_id,
                    PartialStream {
                        total_len: total,
                        next_seq: 1,
                        buf,
                    },
                );
                Ok(DecodedFrame::Partial)
            }
            PeerFrame::ChunkData {
                stream_id,
                seq,
                is_last,
                data,
            } => {
                if self.class == LinkClass::Control {
                    return Err(FrameError::ChunkOnControlLink);
                }
                let Some(entry) = self.partials.get_mut(&stream_id) else {
                    return Err(FrameError::InvalidChunkSequence);
                };
                if seq != entry.next_seq || data.is_empty() {
                    return Err(FrameError::InvalidChunkSequence);
                }
                if entry.buf.len().saturating_add(data.len()) > entry.total_len {
                    return Err(FrameError::InvalidChunkBounds);
                }
                entry.buf.extend_from_slice(&data);
                entry.next_seq += 1;

                if is_last {
                    let completed = self
                        .partials
                        .remove(&stream_id)
                        .expect("stream exists above");
                    self.active_bytes = self.active_bytes.saturating_sub(completed.total_len);
                    if completed.buf.len() != completed.total_len {
                        return Err(FrameError::InvalidChunkBounds);
                    }
                    let msg = PeerMessage::from_slice(&completed.buf).map_err(FrameError::Codec)?;
                    Ok(DecodedFrame::Message(msg))
                } else {
                    if entry.buf.len() == entry.total_len {
                        return Err(FrameError::InvalidChunkBounds);
                    }
                    Ok(DecodedFrame::Partial)
                }
            }
        }
    }
}

/// Converts a node's advertised `ws://` or `wss://` base URL into the exact
/// WebSocket URL targeting `/_autobus/peer`.
pub fn peer_endpoint_url(advertise_url: &str) -> Result<String, String> {
    if !advertise_url.starts_with("ws://") && !advertise_url.starts_with("wss://") {
        return Err(format!(
            "peer URL must start with ws:// or wss://: {advertise_url}"
        ));
    }
    if advertise_url.contains('?') || advertise_url.contains('#') {
        return Err(format!(
            "peer URL must not contain query or fragment: {advertise_url}"
        ));
    }
    let trimmed = advertise_url.trim_end_matches('/');
    if trimmed.ends_with("/_autobus/peer") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("{trimmed}/_autobus/peer"))
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, EpochKey, Incarnation, Member, Offset, ShardId};
    use autobus_core::position::Position;
    use autobus_core::queue::QueueName;
    use autobus_core::record::{Record, RecordFields};
    use autobus_core::wire::{Request, Store};

    use super::*;

    fn large_store_message(payload_bytes: usize) -> PeerMessage {
        let generation = GenerationId([0xaa; 16]);
        let key = EpochKey {
            generation,
            shard: ShardId(3),
            epoch: Epoch::FIRST,
        };
        let seq = Incarnation {
            generation,
            node: NodeId(1),
            boot_slot: Slot(5),
        };
        let rep = Incarnation {
            generation,
            node: NodeId(2),
            boot_slot: Slot(6),
        };
        let record = Record::new(RecordFields {
            position: Position::new(generation, Epoch::FIRST, Offset::new(1).expect("o"))
                .expect("p"),
            queue: QueueName::new("orders").expect("q"),
            timestamp_ms: 1_700_000_000_001,
            msg_id: Some(Bytes::from_static(b"msg-big")),
            headers: Bytes::from_static(b"X-Test: 1\r\n"),
            payload: Bytes::from(vec![0x5a; payload_bytes]),
        });
        PeerMessage::Request(Request::Store(Store {
            member: Member {
                key,
                sequencer: seq,
                replica: rep,
            },
            required_slot: Slot(6),
            committed: Offset::ZERO,
            records: vec![record],
        }))
    }

    #[test]
    fn max_payload_store_chunks_within_frame_bytes_and_reassembles() {
        // 1 MiB client record plus metadata and Store framing exceeds 1 MiB
        // encoded, so Data links split it into <= FRAME_BYTES WS messages.
        let msg = large_store_message(1 << 20);
        assert!(msg.to_bytes().len() > FRAME_BYTES);

        let mut next_stream = 1;
        // Control link refuses anything above MAX_UNCHUNKED.
        assert!(encode_message_frames(LinkClass::Control, &msg, &mut next_stream).is_err());

        // Data link chunks cleanly into <= FRAME_BYTES frames.
        let frames =
            encode_message_frames(LinkClass::Data, &msg, &mut next_stream).expect("chunked");
        assert_eq!(frames.len(), 2);
        for f in &frames {
            assert!(
                f.len() <= FRAME_BYTES,
                "frame len {} > FRAME_BYTES",
                f.len()
            );
        }

        let mut decoder = FrameDecoder::new(LinkClass::Data);
        assert_eq!(decoder.feed(&frames[0]), Ok(DecodedFrame::Partial));
        assert_eq!(decoder.feed(&frames[1]), Ok(DecodedFrame::Message(msg)));

        // Control decoder rejects chunk frames outright.
        let mut ctrl = FrameDecoder::new(LinkClass::Control);
        assert_eq!(ctrl.feed(&frames[0]), Err(FrameError::ChunkOnControlLink));
    }

    #[test]
    fn reassembler_rejects_oversized_and_out_of_order_chunks() {
        let mut dec = FrameDecoder::new(LinkClass::Data);
        let too_big = PeerFrame::ChunkStart {
            stream_id: 1,
            total_len: (MAX_CHUNKED as u32) + 1,
            data: Bytes::from_static(b"abc"),
        }
        .to_bytes();
        assert_eq!(dec.feed(&too_big), Err(FrameError::InvalidChunkBounds));

        let valid_start = PeerFrame::ChunkStart {
            stream_id: 2,
            total_len: (MAX_UNCHUNKED as u32) + 10,
            data: Bytes::from(vec![1u8; 100]),
        }
        .to_bytes();
        assert_eq!(dec.feed(&valid_start), Ok(DecodedFrame::Partial));

        let bad_seq = PeerFrame::ChunkData {
            stream_id: 2,
            seq: 2,
            is_last: false,
            data: Bytes::from_static(b"xyz"),
        }
        .to_bytes();
        assert_eq!(dec.feed(&bad_seq), Err(FrameError::InvalidChunkSequence));
    }

    #[test]
    fn version_negotiation_supports_n_and_n_plus_1() {
        assert_eq!((WIRE_VERSION_MIN, WIRE_VERSION_MAX), (10, 10));
        assert_eq!(
            negotiate_version(WIRE_VERSION_MIN, WIRE_VERSION_MAX, 9, 9),
            None
        );
        assert_eq!(negotiate_version(1, 2, 1, 1), Some(1));
        assert_eq!(negotiate_version(1, 2, 2, 3), Some(2));
        assert_eq!(negotiate_version(1, 1, 2, 3), None);
    }

    #[test]
    fn peer_endpoint_url_appends_peer_path() {
        assert_eq!(
            peer_endpoint_url("ws://127.0.0.1:7422").as_deref(),
            Ok("ws://127.0.0.1:7422/_autobus/peer")
        );
        assert_eq!(
            peer_endpoint_url("wss://n1.example.com/").as_deref(),
            Ok("wss://n1.example.com/_autobus/peer")
        );
        assert_eq!(
            peer_endpoint_url("wss://n1.example.com/_autobus/peer").as_deref(),
            Ok("wss://n1.example.com/_autobus/peer")
        );
        assert!(peer_endpoint_url("http://127.0.0.1:7422").is_err());
        assert!(peer_endpoint_url("ws://127.0.0.1:7422?a=b").is_err());
    }

    #[test]
    fn link_transcript_changes_when_any_of_the_fifteen_inputs_changes() {
        let dn = [0x11u8; 32];
        let an = [0x22u8; 32];
        let base_cluster = ClusterId([0xaa; 16]);
        let base_gen = GenerationId([0xbb; 16]);
        let base_url = "wss://n2.example.com:7422/_autobus/peer";

        let base_input = || TranscriptInput {
            cluster_id: base_cluster,
            recovery_generation: base_gen,
            version: 1,
            capabilities: 0,
            dialer_node: NodeId(1),
            acceptor_node: NodeId(2),
            dialer_boot: Some(Slot(5)),
            acceptor_boot: Some(Slot(6)),
            dialer_nonce: &dn,
            acceptor_nonce: &an,
            dialed_url: base_url,
            class: LinkClass::Control,
            dialer_slot: Slot(10),
            acceptor_slot: Slot(11),
            role: HandshakeRole::Dialer,
        };
        let baseline = build_link_transcript(&base_input());
        assert!(baseline.starts_with(LINK_TRANSCRIPT_DOMAIN));
        assert_eq!(
            baseline.len(),
            LINK_TRANSCRIPT_DOMAIN.len()
                + 16
                + 16
                + 2
                + 8
                + 8
                + 8
                + 9
                + 9
                + 32
                + 32
                + 4
                + base_url.len()
                + 1
                + 8
                + 8
                + 1
        );

        let dn_alt = [0x12u8; 32];
        let an_alt = [0x23u8; 32];
        let variants: Vec<(&str, Vec<u8>)> = vec![
            ("cluster_id", {
                let mut t = base_input();
                t.cluster_id = ClusterId([0xa0; 16]);
                build_link_transcript(&t)
            }),
            ("recovery_generation", {
                let mut t = base_input();
                t.recovery_generation = GenerationId([0xb0; 16]);
                build_link_transcript(&t)
            }),
            ("version", {
                let mut t = base_input();
                t.version = 2;
                build_link_transcript(&t)
            }),
            ("capabilities", {
                let mut t = base_input();
                t.capabilities = 1;
                build_link_transcript(&t)
            }),
            ("dialer_node", {
                let mut t = base_input();
                t.dialer_node = NodeId(9);
                build_link_transcript(&t)
            }),
            ("acceptor_node", {
                let mut t = base_input();
                t.acceptor_node = NodeId(9);
                build_link_transcript(&t)
            }),
            ("dialer_boot", {
                let mut t = base_input();
                t.dialer_boot = None;
                build_link_transcript(&t)
            }),
            ("acceptor_boot", {
                let mut t = base_input();
                t.acceptor_boot = Some(Slot(7));
                build_link_transcript(&t)
            }),
            ("dialer_nonce", {
                let mut t = base_input();
                t.dialer_nonce = &dn_alt;
                build_link_transcript(&t)
            }),
            ("acceptor_nonce", {
                let mut t = base_input();
                t.acceptor_nonce = &an_alt;
                build_link_transcript(&t)
            }),
            ("dialed_url", {
                let mut t = base_input();
                t.dialed_url = "wss://other.example.com:7422/_autobus/peer";
                build_link_transcript(&t)
            }),
            ("class", {
                let mut t = base_input();
                t.class = LinkClass::Data;
                build_link_transcript(&t)
            }),
            ("dialer_slot", {
                let mut t = base_input();
                t.dialer_slot = Slot(12);
                build_link_transcript(&t)
            }),
            ("acceptor_slot", {
                let mut t = base_input();
                t.acceptor_slot = Slot(12);
                build_link_transcript(&t)
            }),
            ("role", {
                let mut t = base_input();
                t.role = HandshakeRole::Acceptor;
                build_link_transcript(&t)
            }),
        ];
        assert_eq!(variants.len(), 15);
        for (field, bytes) in variants {
            assert_ne!(
                bytes, baseline,
                "mutating {field} must change the link transcript"
            );
        }
    }

    #[test]
    fn node_removed_transcript_and_split_reject_variants_round_trip() {
        let nonce = [0xaa; 32];
        let nonce_alt = [0xab; 32];
        let base_input = || NodeRemovedTranscriptInput {
            cluster_id: ClusterId([0x11; 16]),
            recovery_generation: GenerationId([0x22; 16]),
            dialer_node: NodeId(4),
            acceptor_node: NodeId(1),
            dialer_nonce: &nonce,
            removed_slot: Slot(412),
        };
        let baseline = build_node_removed_transcript(&base_input());
        assert!(baseline.starts_with(NODE_REMOVED_TRANSCRIPT_DOMAIN));
        assert!(!baseline.starts_with(LINK_TRANSCRIPT_DOMAIN));
        assert!(!baseline.starts_with(PROBE_TRANSCRIPT_DOMAIN));
        assert!(!baseline.starts_with(JOIN_TRANSCRIPT_DOMAIN));

        let variants: [(&str, Vec<u8>); 6] = [
            ("cluster_id", {
                let mut t = base_input();
                t.cluster_id = ClusterId([0x99; 16]);
                build_node_removed_transcript(&t)
            }),
            ("recovery_generation", {
                let mut t = base_input();
                t.recovery_generation = GenerationId([0x99; 16]);
                build_node_removed_transcript(&t)
            }),
            ("dialer_node", {
                let mut t = base_input();
                t.dialer_node = NodeId(5);
                build_node_removed_transcript(&t)
            }),
            ("acceptor_node", {
                let mut t = base_input();
                t.acceptor_node = NodeId(2);
                build_node_removed_transcript(&t)
            }),
            ("dialer_nonce", {
                let mut t = base_input();
                t.dialer_nonce = &nonce_alt;
                build_node_removed_transcript(&t)
            }),
            ("removed_slot", {
                let mut t = base_input();
                t.removed_slot = Slot(413);
                build_node_removed_transcript(&t)
            }),
        ];
        for (field, bytes) in variants {
            assert_ne!(
                bytes, baseline,
                "mutating {field} must change the node-removed transcript"
            );
        }

        let blocked = HandshakeReject::NodeBlocked;
        let removed = HandshakeReject::NodeRemoved {
            slot: Slot(412),
            signature: [0x5a; 64],
        };
        let banned = HandshakeReject::BootBanned;
        for reject in [&blocked, &removed, &banned] {
            let encoded = ServerHandshakeMsg::Reject(reject.clone()).to_bytes();
            assert_eq!(
                ServerHandshakeMsg::from_slice(&encoded),
                Ok(ServerHandshakeMsg::Reject(reject.clone()))
            );
        }
        assert_eq!(blocked.to_string(), "an operator blocked this node");
        assert!(
            removed
                .to_string()
                .contains("an operator removed this node from the cluster")
        );
        assert!(removed.to_string().contains("412"));
        assert_eq!(banned.to_string(), "this boot incarnation is banned");
    }

    #[test]
    fn decoder_and_encoder_enforce_all_frame_bounds_and_edge_cases() {
        use autobus_core::wire::RegistryMessage;

        let msg_of_len = |target_len: usize| -> PeerMessage {
            let payload_len = target_len - 6;
            let msg = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![
                0x3c;
                payload_len
            ])));
            assert_eq!(msg.to_bytes().len(), target_len);
            msg
        };

        let mut sid = 1;
        let exact_unchunked = msg_of_len(MAX_UNCHUNKED);
        let frames_u = encode_message_frames(LinkClass::Control, &exact_unchunked, &mut sid)
            .expect("MAX_UNCHUNKED fits Control");
        assert_eq!(frames_u.len(), 1);
        assert!(frames_u[0].len() <= FRAME_BYTES);

        let one_over_unchunked = msg_of_len(MAX_UNCHUNKED + 1);
        assert!(encode_message_frames(LinkClass::Control, &one_over_unchunked, &mut sid).is_err());
        let frames_2 = encode_message_frames(LinkClass::Data, &one_over_unchunked, &mut sid)
            .expect("MAX_UNCHUNKED + 1 chunks into 2 frames on Data");
        assert_eq!(frames_2.len(), 2);
        let mut dec = FrameDecoder::new(LinkClass::Data);
        assert_eq!(dec.feed(&frames_2[0]), Ok(DecodedFrame::Partial));
        assert_eq!(
            dec.feed(&frames_2[1]),
            Ok(DecodedFrame::Message(one_over_unchunked))
        );

        let exact_chunked = msg_of_len(MAX_CHUNKED);
        let frames_max = encode_message_frames(LinkClass::Data, &exact_chunked, &mut sid)
            .expect("MAX_CHUNKED fits Data");
        for f in &frames_max {
            assert!(f.len() <= FRAME_BYTES);
        }
        let mut dec_max = FrameDecoder::new(LinkClass::Data);
        for (i, f) in frames_max.iter().enumerate() {
            let res = dec_max.feed(f).expect("decode max chunked");
            if i + 1 < frames_max.len() {
                assert_eq!(res, DecodedFrame::Partial);
            } else {
                assert_eq!(res, DecodedFrame::Message(exact_chunked.clone()));
            }
        }

        let one_over_chunked = msg_of_len(MAX_CHUNKED + 1);
        assert_eq!(
            encode_message_frames(LinkClass::Data, &one_over_chunked, &mut sid),
            Err(FrameTooLarge {
                len: MAX_CHUNKED + 1,
                limit: MAX_CHUNKED,
            })
        );

        let mut d = FrameDecoder::new(LinkClass::Data);
        assert_eq!(
            d.feed(&vec![0u8; FRAME_BYTES + 1]),
            Err(FrameError::OversizedFrame(FRAME_BYTES + 1))
        );
        assert!(matches!(d.feed(&[]), Err(FrameError::Codec(_))));
        assert!(matches!(d.feed(&[0xff]), Err(FrameError::Codec(_))));

        let mut with_trailing = frames_u[0].to_vec();
        with_trailing.push(0x00);
        assert!(matches!(d.feed(&with_trailing), Err(FrameError::Codec(_))));

        let mut inner_trailing =
            PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 }).to_bytes();
        inner_trailing.push(0x00);
        let single_inner_trailing = PeerFrame::Single(Bytes::from(inner_trailing)).to_bytes();
        assert!(matches!(
            d.feed(&single_inner_trailing),
            Err(FrameError::Codec(_))
        ));

        let over_single = PeerFrame::Single(Bytes::from(vec![0u8; MAX_UNCHUNKED + 1])).to_bytes();
        assert!(over_single.len() <= FRAME_BYTES);
        assert_eq!(d.feed(&over_single), Err(FrameError::InvalidChunkBounds));

        assert_eq!(
            d.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 10,
                    total_len: MAX_UNCHUNKED as u32,
                    data: Bytes::from_static(b"a"),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkBounds)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 11,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::new(),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkBounds)
        );
        let whole_start = PeerFrame::ChunkStart {
            stream_id: 12,
            total_len: (MAX_UNCHUNKED + 1) as u32,
            data: Bytes::from(vec![1u8; MAX_UNCHUNKED + 1]),
        }
        .to_bytes();
        assert!(whole_start.len() <= FRAME_BYTES);
        assert_eq!(d.feed(&whole_start), Err(FrameError::InvalidChunkBounds));

        let mut ctrl = FrameDecoder::new(LinkClass::Control);
        assert_eq!(
            ctrl.feed(
                &PeerFrame::ChunkData {
                    stream_id: 1,
                    seq: 1,
                    is_last: true,
                    data: Bytes::from_static(b"a"),
                }
                .to_bytes()
            ),
            Err(FrameError::ChunkOnControlLink)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkData {
                    stream_id: 999,
                    seq: 1,
                    is_last: true,
                    data: Bytes::from_static(b"a"),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkSequence)
        );

        assert_eq!(
            d.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 20,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::from(vec![0u8; MAX_UNCHUNKED]),
                }
                .to_bytes()
            ),
            Ok(DecodedFrame::Partial)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 20,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::from_static(b"x"),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkSequence)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkData {
                    stream_id: 20,
                    seq: 1,
                    is_last: false,
                    data: Bytes::new(),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkSequence)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkData {
                    stream_id: 20,
                    seq: 1,
                    is_last: true,
                    data: Bytes::from(vec![0u8; 11]),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkBounds)
        );
        assert_eq!(
            d.feed(
                &PeerFrame::ChunkData {
                    stream_id: 20,
                    seq: 1,
                    is_last: false,
                    data: Bytes::from(vec![0u8; 10]),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkBounds)
        );

        let mut d2 = FrameDecoder::new(LinkClass::Data);
        assert_eq!(
            d2.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 1,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::from(vec![0u8; 100]),
                }
                .to_bytes()
            ),
            Ok(DecodedFrame::Partial)
        );
        assert_eq!(
            d2.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 2,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::from(vec![0u8; 100]),
                }
                .to_bytes()
            ),
            Ok(DecodedFrame::Partial)
        );
        assert_eq!(
            d2.feed(
                &PeerFrame::ChunkStart {
                    stream_id: 3,
                    total_len: (MAX_UNCHUNKED + 10) as u32,
                    data: Bytes::from(vec![0u8; 100]),
                }
                .to_bytes()
            ),
            Err(FrameError::TooManyReassemblies)
        );
        assert_eq!(
            d2.feed(
                &PeerFrame::ChunkData {
                    stream_id: 1,
                    seq: 1,
                    is_last: true,
                    data: Bytes::from(vec![0u8; 10]),
                }
                .to_bytes()
            ),
            Err(FrameError::InvalidChunkBounds)
        );
    }

    #[test]
    fn join_submit_transcript_binds_seed_request_kind_and_fields() {
        use autobus_core::id::{ReplicaId, Roles, TokenId};
        use autobus_core::wire::{JoinRequest, RebindRequest};

        let cluster = ClusterId([0xaa; 16]);
        let gen_id = GenerationId([0xbb; 16]);
        let joiner_key = NodeKey([0x11; 32]);
        let seed_key = NodeKey([0x22; 32]);
        let jn = [0x33u8; 32];
        let sn = [0x44u8; 32];
        let url = "wss://seed.example.com:7422/_autobus/peer";

        let base_join = JoinRequest {
            cluster,
            token: TokenId([0x55; 16]),
            secret: [0x66; 32],
            url: "wss://node.example.com:7422".into(),
            zone: Some("us-east-1a".into()),
            roles: Roles::ALL,
        };
        let base_rebind = RebindRequest {
            cluster,
            generation: gen_id,
            node: NodeId(7),
            previous: ReplicaId(7),
            operation: [0x77; 16],
            last_boot: Some(Incarnation {
                generation: gen_id,
                node: NodeId(7),
                boot_slot: Slot(12),
            }),
        };

        let join_req = SeedRequest::Join(base_join.clone());
        let rebind_req = SeedRequest::Rebind(base_rebind.clone());

        // Round-trip both JoinSubmit variants on the wire.
        for req in [&join_req, &rebind_req] {
            let submit = JoinSubmit {
                request: req.clone(),
                signature: [0x99; 64],
            };
            let decoded = JoinSubmit::from_slice(&submit.to_bytes()).expect("decode JoinSubmit");
            assert_eq!(decoded, submit);
        }

        let t_join = build_join_submit_transcript(
            cluster,
            WIRE_VERSION_MAX,
            joiner_key,
            seed_key,
            &jn,
            &sn,
            url,
            &join_req,
        );
        let t_rebind = build_join_submit_transcript(
            cluster,
            WIRE_VERSION_MAX,
            joiner_key,
            seed_key,
            &jn,
            &sn,
            url,
            &rebind_req,
        );
        assert_ne!(
            t_join, t_rebind,
            "Join vs Rebind kind must change transcript"
        );

        // Every mutated JoinRequest field must change the signed transcript.
        let join_mutations = [
            ("cluster", {
                let mut r = base_join.clone();
                r.cluster = ClusterId([0xa0; 16]);
                r
            }),
            ("token", {
                let mut r = base_join.clone();
                r.token = TokenId([0x56; 16]);
                r
            }),
            ("secret", {
                let mut r = base_join.clone();
                r.secret[0] ^= 1;
                r
            }),
            ("url", {
                let mut r = base_join.clone();
                r.url = "wss://other.example.com:7422".into();
                r
            }),
            ("zone", {
                let mut r = base_join.clone();
                r.zone = None;
                r
            }),
            ("roles", {
                let mut r = base_join;
                r.roles = Roles::STORAGE;
                r
            }),
        ];
        for (field, mutated) in join_mutations {
            let t = build_join_submit_transcript(
                cluster,
                WIRE_VERSION_MAX,
                joiner_key,
                seed_key,
                &jn,
                &sn,
                url,
                &SeedRequest::Join(mutated),
            );
            assert_ne!(
                t, t_join,
                "mutating JoinRequest.{field} must change transcript"
            );
        }

        // Every mutated RebindRequest field must change the signed transcript.
        let rebind_mutations = [
            ("cluster", {
                let mut r = base_rebind.clone();
                r.cluster = ClusterId([0xa0; 16]);
                r
            }),
            ("generation", {
                let mut r = base_rebind.clone();
                r.generation = GenerationId([0xb0; 16]);
                r
            }),
            ("node", {
                let mut r = base_rebind.clone();
                r.node = NodeId(8);
                r
            }),
            ("previous", {
                let mut r = base_rebind.clone();
                r.previous = ReplicaId(8);
                r
            }),
            ("operation", {
                let mut r = base_rebind.clone();
                r.operation[15] ^= 1;
                r
            }),
            ("last_boot", {
                let mut r = base_rebind;
                r.last_boot = None;
                r
            }),
        ];
        for (field, mutated) in rebind_mutations {
            let t = build_join_submit_transcript(
                cluster,
                WIRE_VERSION_MAX,
                joiner_key,
                seed_key,
                &jn,
                &sn,
                url,
                &SeedRequest::Rebind(mutated),
            );
            assert_ne!(
                t, t_rebind,
                "mutating RebindRequest.{field} must change transcript"
            );
        }
    }

    #[test]
    fn connect_hello_ignores_trailing_bytes_on_link_and_join_but_rejects_on_probe() {
        let link = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX + 1,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: ClusterId([0x11; 16]),
            recovery_generation: GenerationId([0x22; 16]),
            node: NodeId(3),
            boot_slot: Some(Slot(9)),
            nonce: [0x33; 32],
            dialed_url: "wss://n1.example.com:7422/_autobus/peer".into(),
            class: LinkClass::Control,
            registry_slot: Slot(42),
        };
        let mut link_bytes = ConnectHello::Link(link.clone()).to_bytes();
        link_bytes.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(
            ConnectHello::from_slice(&link_bytes),
            Err(DecodeError::TrailingBytes(4))
        );
        assert_eq!(
            ConnectHello::decode_hello(&link_bytes),
            Ok(ConnectHello::Link(link))
        );

        let join = JoinHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX + 1,
            key: NodeKey([0x44; 32]),
            nonce: [0x55; 32],
            dialed_url: "wss://seed.example.com:7422/_autobus/peer".into(),
        };
        let mut join_bytes = ConnectHello::Join(join.clone()).to_bytes();
        join_bytes.extend_from_slice(&[0x01, 0x02, 0x03]);
        assert_eq!(
            ConnectHello::from_slice(&join_bytes),
            Err(DecodeError::TrailingBytes(3))
        );
        assert_eq!(
            ConnectHello::decode_hello(&join_bytes),
            Ok(ConnectHello::Join(join))
        );

        let probe = ProbeHello {
            nonce: [0x66; 32],
            dialed_url: "wss://n2.example.com:7422/_autobus/peer".into(),
        };
        let mut probe_bytes = ConnectHello::Probe(probe.clone()).to_bytes();
        assert_eq!(
            ConnectHello::decode_hello(&probe_bytes),
            Ok(ConnectHello::Probe(probe))
        );
        probe_bytes.push(0x99);
        assert_eq!(
            ConnectHello::decode_hello(&probe_bytes),
            Err(DecodeError::TrailingBytes(1))
        );
    }

    #[test]
    fn wire_bytes_and_transcripts_are_pinned_for_v1() {
        use autobus_core::id::{ReplicaId, Roles, TokenId};
        use autobus_core::wire::{JoinRequest, RebindRequest};
        use sha2::{Digest, Sha256};

        fn hash_samples(samples: &[Vec<u8>]) -> String {
            let mut hasher = Sha256::new();
            for bytes in samples {
                hasher.update((bytes.len() as u64).to_le_bytes());
                hasher.update(bytes);
            }
            let digest = hasher.finalize();
            let mut hex = String::with_capacity(64);
            for b in digest {
                use std::fmt::Write as _;
                let _ = write!(&mut hex, "{b:02x}");
            }
            hex
        }

        let mut mismatches = Vec::new();
        let mut check_pin = |group: &str, samples: &[Vec<u8>], pinned: &str| {
            let actual = hash_samples(samples);
            if actual != pinned {
                mismatches.push(format!("{group}: got {actual}, pinned {pinned}"));
            }
        };

        fn round_trip<T: Encode + Decode + PartialEq + std::fmt::Debug>(val: &T) -> Vec<u8> {
            let bytes = val.to_bytes();
            let decoded = T::from_slice(&bytes).expect("round-trip decode");
            assert_eq!(&decoded, val);
            bytes
        }

        // Exhaustive match witnesses ensure any new enum variant fails compilation
        // until added to the pinned samples below.
        fn cover_connect_hello(v: &ConnectHello) -> u8 {
            match v {
                ConnectHello::Link(_) => 0,
                ConnectHello::Probe(_) => 1,
                ConnectHello::Join(_) => 2,
            }
        }
        fn cover_handshake_reject(v: &HandshakeReject) -> u8 {
            match v {
                HandshakeReject::ClusterMismatch => 0,
                HandshakeReject::GenerationMismatch { .. } => 1,
                HandshakeReject::IncompatibleVersion { .. } => 2,
                HandshakeReject::UnknownNode => 3,
                HandshakeReject::NodeBlocked => 4,
                HandshakeReject::StaleBoot { .. } => 5,
                HandshakeReject::ClassNotAllowedBeforeBoot => 6,
                HandshakeReject::BadSignature => 7,
                HandshakeReject::Protocol(_) => 8,
                HandshakeReject::NodeRemoved { .. } => 9,
                HandshakeReject::BootBanned => 10,
            }
        }
        fn cover_server_handshake(v: &ServerHandshakeMsg) -> u8 {
            match v {
                ServerHandshakeMsg::Hello(_) => 0,
                ServerHandshakeMsg::Reject(_) => 1,
            }
        }
        fn cover_server_auth_ack(v: &ServerAuthAck) -> u8 {
            match v {
                ServerAuthAck::Ok => 0,
                ServerAuthAck::Reject(_) => 1,
            }
        }
        fn cover_join_server_hello(v: &JoinServerHello) -> u8 {
            match v {
                JoinServerHello::Challenge { .. } => 0,
                JoinServerHello::Reject(_) => 1,
            }
        }
        fn cover_seed_request(v: &SeedRequest) -> u8 {
            match v {
                SeedRequest::Join(_) => 0,
                SeedRequest::Rebind(_) => 1,
            }
        }
        fn cover_peer_frame(v: &PeerFrame) -> u8 {
            match v {
                PeerFrame::Single(_) => 0,
                PeerFrame::ChunkStart { .. } => 1,
                PeerFrame::ChunkData { .. } => 2,
                PeerFrame::Ping { .. } => 3,
                PeerFrame::Pong { .. } => 4,
            }
        }
        fn cover_role(v: HandshakeRole) -> u8 {
            match v {
                HandshakeRole::Dialer => 0,
                HandshakeRole::Acceptor => 1,
            }
        }
        fn cover_class(v: LinkClass) -> u8 {
            match v {
                LinkClass::Control => 0,
                LinkClass::Data => 1,
                LinkClass::Bulk => 2,
            }
        }

        let cluster = ClusterId([0x10; 16]);
        let gen1 = GenerationId([0x20; 16]);
        let gen2 = GenerationId([0x21; 16]);
        let key1 = NodeKey([0x31; 32]);
        let key2 = NodeKey([0x32; 32]);
        let nonce1 = [0x41u8; 32];
        let nonce2 = [0x42u8; 32];
        let sig1 = [0x51u8; 64];
        let sig2 = [0x52u8; 64];
        let url = "wss://peer.example.com:7422/_autobus/peer";

        // 1. Hello messages (ClientHello, ServerHello, ServerHandshakeMsg,
        //    all 11 HandshakeReject variants, ClientAuth, ServerAuthAck).
        let client_hellos = [
            ClientHello {
                min_version: 10,
                max_version: 10,
                capabilities: 0,
                cluster_id: cluster,
                recovery_generation: gen1,
                node: NodeId(1),
                boot_slot: None,
                nonce: nonce1,
                dialed_url: url.into(),
                class: LinkClass::Control,
                registry_slot: Slot(0),
            },
            ClientHello {
                min_version: 10,
                max_version: 11,
                capabilities: 7,
                cluster_id: cluster,
                recovery_generation: gen1,
                node: NodeId(2),
                boot_slot: Some(Slot(15)),
                nonce: nonce2,
                dialed_url: url.into(),
                class: LinkClass::Data,
                registry_slot: Slot(99),
            },
            ClientHello {
                min_version: 10,
                max_version: 10,
                capabilities: 0,
                cluster_id: cluster,
                recovery_generation: gen2,
                node: NodeId(3),
                boot_slot: Some(Slot(22)),
                nonce: nonce1,
                dialed_url: url.into(),
                class: LinkClass::Bulk,
                registry_slot: Slot(120),
            },
        ];
        let server_hellos = [
            ServerHello {
                version: 10,
                capabilities: 0,
                recovery_generation: gen1,
                node: NodeId(2),
                boot_slot: None,
                nonce: nonce2,
                registry_slot: Slot(10),
                signature: sig1,
            },
            ServerHello {
                version: 10,
                capabilities: 3,
                recovery_generation: gen1,
                node: NodeId(2),
                boot_slot: Some(Slot(16)),
                nonce: nonce2,
                registry_slot: Slot(105),
                signature: sig2,
            },
        ];
        let all_rejects = [
            HandshakeReject::ClusterMismatch,
            HandshakeReject::GenerationMismatch {
                local: gen1,
                remote: gen2,
            },
            HandshakeReject::IncompatibleVersion {
                local_min: 10,
                local_max: 10,
            },
            HandshakeReject::UnknownNode,
            HandshakeReject::NodeBlocked,
            HandshakeReject::StaleBoot { current: Slot(77) },
            HandshakeReject::ClassNotAllowedBeforeBoot,
            HandshakeReject::BadSignature,
            HandshakeReject::Protocol("bad frame".into()),
            HandshakeReject::NodeRemoved {
                slot: Slot(88),
                signature: sig1,
            },
            HandshakeReject::BootBanned,
        ];
        let mut reject_tags: Vec<u8> = all_rejects.iter().map(cover_handshake_reject).collect();
        reject_tags.sort_unstable();
        assert_eq!(reject_tags, (0..=10).collect::<Vec<u8>>());

        let mut hello_samples = Vec::new();
        let mut connect_tags = Vec::new();
        let mut class_tags = Vec::new();
        for ch in &client_hellos {
            class_tags.push(cover_class(ch.class));
            let wrapped = ConnectHello::Link(ch.clone());
            connect_tags.push(cover_connect_hello(&wrapped));
            hello_samples.push(round_trip(&wrapped));
        }
        class_tags.sort_unstable();
        assert_eq!(class_tags, vec![0, 1, 2]);

        let mut sh_tags = Vec::new();
        for sh in &server_hellos {
            let msg = ServerHandshakeMsg::Hello(Box::new(sh.clone()));
            sh_tags.push(cover_server_handshake(&msg));
            hello_samples.push(round_trip(&msg));
        }
        for r in &all_rejects {
            let msg = ServerHandshakeMsg::Reject(r.clone());
            sh_tags.push(cover_server_handshake(&msg));
            hello_samples.push(round_trip(&msg));
        }
        sh_tags.sort_unstable();
        sh_tags.dedup();
        assert_eq!(sh_tags, vec![0, 1]);

        hello_samples.push(round_trip(&ClientAuth { signature: sig1 }));
        let ack_msgs = [
            ServerAuthAck::Ok,
            ServerAuthAck::Reject(HandshakeReject::BadSignature),
        ];
        let mut ack_tags = Vec::new();
        for ack in &ack_msgs {
            ack_tags.push(cover_server_auth_ack(ack));
            hello_samples.push(round_trip(ack));
        }
        assert_eq!(ack_tags, vec![0, 1]);

        // 2. Join messages (ConnectHello::Join, JoinServerHello, JoinSubmit).
        let join_hello = JoinHello {
            min_version: 10,
            max_version: 10,
            key: key1,
            nonce: nonce1,
            dialed_url: url.into(),
        };
        let join_wrapped = ConnectHello::Join(join_hello);
        connect_tags.push(cover_connect_hello(&join_wrapped));
        let join_server_msgs = [
            JoinServerHello::Challenge {
                version: 10,
                cluster_id: cluster,
                seed_key: key2,
                nonce: nonce2,
                signature: sig1,
            },
            JoinServerHello::Reject(HandshakeReject::IncompatibleVersion {
                local_min: 10,
                local_max: 10,
            }),
        ];
        let mut jsh_tags = Vec::new();
        let mut join_samples = vec![round_trip(&join_wrapped)];
        for msg in &join_server_msgs {
            jsh_tags.push(cover_join_server_hello(msg));
            join_samples.push(round_trip(msg));
        }
        assert_eq!(jsh_tags, vec![0, 1]);

        let join_req_zone = SeedRequest::Join(JoinRequest {
            cluster,
            token: TokenId([0x61; 16]),
            secret: [0x62; 32],
            url: "wss://n4.example.com:7422".into(),
            zone: Some("us-east-1a".into()),
            roles: Roles::ALL,
        });
        let join_req_no_zone = SeedRequest::Join(JoinRequest {
            cluster,
            token: TokenId([0x63; 16]),
            secret: [0x64; 32],
            url: "wss://n5.example.com:7422".into(),
            zone: None,
            roles: Roles::STORAGE,
        });
        let rebind_req_boot = SeedRequest::Rebind(RebindRequest {
            cluster,
            generation: gen1,
            node: NodeId(4),
            previous: ReplicaId(4),
            operation: [0x65; 16],
            last_boot: Some(Incarnation {
                generation: gen1,
                node: NodeId(4),
                boot_slot: Slot(12),
            }),
        });
        let rebind_req_no_boot = SeedRequest::Rebind(RebindRequest {
            cluster,
            generation: gen1,
            node: NodeId(5),
            previous: ReplicaId(5),
            operation: [0x66; 16],
            last_boot: None,
        });
        let mut seed_req_tags = Vec::new();
        for req in [
            &join_req_zone,
            &join_req_no_zone,
            &rebind_req_boot,
            &rebind_req_no_boot,
        ] {
            seed_req_tags.push(cover_seed_request(req));
            join_samples.push(round_trip(&JoinSubmit {
                request: req.clone(),
                signature: sig2,
            }));
        }
        seed_req_tags.sort_unstable();
        seed_req_tags.dedup();
        assert_eq!(seed_req_tags, vec![0, 1]);

        // 3. Probe messages (ConnectHello::Probe, ProbeReply).
        let probe_wrapped = ConnectHello::Probe(ProbeHello {
            nonce: nonce1,
            dialed_url: url.into(),
        });
        connect_tags.push(cover_connect_hello(&probe_wrapped));
        connect_tags.sort_unstable();
        connect_tags.dedup();
        assert_eq!(connect_tags, vec![0, 1, 2]);
        let probe_samples = vec![
            round_trip(&probe_wrapped),
            round_trip(&ProbeReply {
                key: key2,
                peer: None,
                signature: sig1,
            }),
            round_trip(&ProbeReply {
                key: key2,
                peer: Some(PeerId {
                    node: NodeId(2),
                    boot: Some(Slot(16)),
                }),
                signature: sig2,
            }),
        ];

        // 4. PeerFrame (all 5 variants including ChunkData is_last false/true).
        let frames = [
            PeerFrame::Single(Bytes::from_static(b"hello-frame")),
            PeerFrame::ChunkStart {
                stream_id: 7,
                total_len: 1_500_000,
                data: Bytes::from_static(b"chunk-0"),
            },
            PeerFrame::ChunkData {
                stream_id: 7,
                seq: 1,
                is_last: false,
                data: Bytes::from_static(b"chunk-1"),
            },
            PeerFrame::ChunkData {
                stream_id: 7,
                seq: 2,
                is_last: true,
                data: Bytes::from_static(b"chunk-2"),
            },
            PeerFrame::Ping { seq: 42 },
            PeerFrame::Pong { seq: 42 },
        ];
        let mut frame_tags: Vec<u8> = frames.iter().map(cover_peer_frame).collect();
        frame_tags.sort_unstable();
        frame_tags.dedup();
        assert_eq!(frame_tags, vec![0, 1, 2, 3, 4]);
        let frame_samples: Vec<Vec<u8>> = frames.iter().map(round_trip).collect();

        // 5-8. The four signed transcripts.
        let mut role_tags = Vec::new();
        let mut link_transcript_samples = Vec::new();
        for (role, class, d_boot, a_boot) in [
            (HandshakeRole::Dialer, LinkClass::Control, None, None),
            (
                HandshakeRole::Acceptor,
                LinkClass::Data,
                Some(Slot(5)),
                Some(Slot(6)),
            ),
            (HandshakeRole::Dialer, LinkClass::Bulk, Some(Slot(7)), None),
        ] {
            role_tags.push(cover_role(role));
            link_transcript_samples.push(build_link_transcript(&TranscriptInput {
                cluster_id: cluster,
                recovery_generation: gen1,
                version: 10,
                capabilities: 0,
                dialer_node: NodeId(1),
                acceptor_node: NodeId(2),
                dialer_boot: d_boot,
                acceptor_boot: a_boot,
                dialer_nonce: &nonce1,
                acceptor_nonce: &nonce2,
                dialed_url: url,
                class,
                dialer_slot: Slot(10),
                acceptor_slot: Slot(11),
                role,
            }));
        }
        role_tags.sort_unstable();
        role_tags.dedup();
        assert_eq!(role_tags, vec![0, 1]);

        let probe_transcript_samples = vec![
            build_probe_transcript(&nonce1, url, key2, None),
            build_probe_transcript(
                &nonce1,
                url,
                key2,
                Some(PeerId {
                    node: NodeId(2),
                    boot: Some(Slot(16)),
                }),
            ),
        ];

        let join_transcript_samples = vec![
            build_join_challenge_transcript(cluster, 10, key1, key2, &nonce1, &nonce2, url),
            build_join_submit_transcript(
                cluster,
                10,
                key1,
                key2,
                &nonce1,
                &nonce2,
                url,
                &join_req_zone,
            ),
            build_join_submit_transcript(
                cluster,
                10,
                key1,
                key2,
                &nonce1,
                &nonce2,
                url,
                &rebind_req_boot,
            ),
        ];

        let node_removed_transcript_samples =
            vec![build_node_removed_transcript(&NodeRemovedTranscriptInput {
                cluster_id: cluster,
                recovery_generation: gen1,
                dialer_node: NodeId(4),
                acceptor_node: NodeId(1),
                dialer_nonce: &nonce1,
                removed_slot: Slot(412),
            })];

        check_pin(
            "hello",
            &hello_samples,
            "06f46b3c12fb14ccaf70f420cbd12a0218e5bccbe51e749c4a5358ed6df79480",
        );
        check_pin(
            "join",
            &join_samples,
            "0c0edc363ee71aebf80c04908d7f37fa49647577e74d0db5c6505657616291a8",
        );
        check_pin(
            "probe",
            &probe_samples,
            "a897de0de2062f37f991c2e808c381c055fe7d066d5ad594dc549681779477d5",
        );
        check_pin(
            "frames",
            &frame_samples,
            "07bfc250fa593b389e4c24aff172c7e739128853747bf2c647634ce2c1cf77b8",
        );
        check_pin(
            "link_transcript",
            &link_transcript_samples,
            "d400b143cd404be937b96bf7067a172dd4a931b51b96522058d82024e6d75aaf",
        );
        check_pin(
            "probe_transcript",
            &probe_transcript_samples,
            "22c7163c95b6c2f3f2396be4010a656b39947c02488ae6734b589cbd306e4248",
        );
        check_pin(
            "join_transcript",
            &join_transcript_samples,
            "fe5ae7a5e685e425c8b3545b3abeef59c424bf91c899933f05366ad8b682b813",
        );
        check_pin(
            "node_removed_transcript",
            &node_removed_transcript_samples,
            "74421270ae17016d911ed4193d539b3a13267dcafcff29141ff7cd2b05fb1714",
        );
        assert!(
            mismatches.is_empty(),
            "wire bytes changed ({}): count WIRE_VERSION_MAX up (or add a new tag for probe / new domain for transcripts) or take the change back",
            mismatches.join("; ")
        );
    }
}

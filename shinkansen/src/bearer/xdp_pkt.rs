//! L2 (Ethernet) / L3 (IPv4 + IPv6) / L4 (UDP) packet header encoder,
//! decoder, and software checksum implementation for the AF_XDP bearer
//! (`docs/network/af-xdp.md`), backed by `etherparse`.
//!
//! AF_XDP bypasses the kernel network stack and checksum offloads by
//! default, so frames placed in the UMEM TX ring must carry valid
//! Ethernet, IP, and UDP headers, and frames dequeued from the UMEM RX
//! ring must be validated before their payload offset is handed to
//! `OwnedRecv::new_at`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use etherparse::checksum::Sum16BitWords;
use etherparse::err::{ipv4, ipv6};
use etherparse::{
    EtherType, Ethernet2Header, Ethernet2HeaderSlice, IpNumber, Ipv4Header, Ipv4HeaderSlice,
    Ipv6FlowLabel, Ipv6Header, Ipv6HeaderSlice, SingleVlanHeader, SingleVlanHeaderSlice,
    UdpHeader, UdpHeaderSlice,
};

/// Ethernet header length without 802.1Q VLAN tag.
pub const ETH_HDR_LEN: usize = Ethernet2Header::LEN;
/// 802.1Q VLAN tag length (TPID + TCI).
pub const VLAN_TAG_LEN: usize = SingleVlanHeader::LEN;
/// Standard IPv4 header length (IHL = 5, no IP options).
pub const IPV4_HDR_LEN: usize = Ipv4Header::MIN_LEN;
/// IPv6 fixed header length.
pub const IPV6_HDR_LEN: usize = Ipv6Header::LEN;
/// UDP header length.
pub const UDP_HDR_LEN: usize = UdpHeader::LEN;

/// Combined untagged Ethernet + IPv4 + UDP header length (42 B).
pub const HDR_LEN_V4: usize = ETH_HDR_LEN + IPV4_HDR_LEN + UDP_HDR_LEN;
/// Combined untagged Ethernet + IPv6 + UDP header length (62 B).
pub const HDR_LEN_V6: usize = ETH_HDR_LEN + IPV6_HDR_LEN + UDP_HDR_LEN;

/// EtherType for IPv4.
pub const ETH_P_IP: u16 = EtherType::IPV4.0;
/// EtherType for IPv6.
pub const ETH_P_IPV6: u16 = EtherType::IPV6.0;
/// EtherType for 802.1Q VLAN-tagged frame.
pub const ETH_P_8021Q: u16 = EtherType::VLAN_TAGGED_FRAME.0;

/// IP protocol number for UDP.
pub const IPPROTO_UDP: u8 = IpNumber::UDP.0;

/// Default TTL / Hop Limit stamped on outbound packets.
const DEFAULT_TTL: u8 = 64;

/// Maximum UDP packet payload + header length that fits in a 16-bit
/// UDP length field.
const UDP_MAX_LEN: usize = u16::MAX as usize;

/// Error returned when encoding or decoding an L2/L3/L4 UDP frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PktError {
    /// Output buffer is too small for headers + payload.
    #[error("output buffer too small")]
    BufferTooSmall,
    /// Input frame is shorter than required for the layer header or
    /// advertised length.
    #[error("packet truncated")]
    Truncated,
    /// Unsupported EtherType (neither IPv4, IPv6, nor single 802.1Q).
    #[error("unsupported ethertype 0x{0:04x}")]
    UnsupportedEtherType(u16),
    /// IP version nibble does not match the EtherType.
    #[error("invalid IP version {0}")]
    InvalidIpVersion(u8),
    /// IPv4 header length (`IHL * 4`) is `< 20` or exceeds frame.
    #[error("invalid IPv4 header length {0}")]
    InvalidIhl(usize),
    /// IPv4 total length is smaller than the header length or exceeds frame.
    #[error("invalid IP total length {0}")]
    InvalidTotalLength(usize),
    /// L3 protocol / next-header is not UDP (17).
    #[error("non-UDP protocol {0}")]
    NotUdp(u8),
    /// IPv4 packet is fragmented (MF set or fragment offset > 0).
    #[error("fragmented IPv4 packet")]
    Fragmented,
    /// IPv4 header checksum did not verify.
    #[error("bad IPv4 header checksum")]
    BadIpv4Checksum,
    /// UDP header length is `< 8` or exceeds the IP payload.
    #[error("invalid UDP length {0}")]
    InvalidUdpLength(usize),
    /// UDP checksum was zero on IPv6 (forbidden by RFC 8200).
    #[error("zero UDP checksum on IPv6")]
    MissingIpv6UdpChecksum,
    /// UDP checksum did not verify.
    #[error("bad UDP checksum")]
    BadUdpChecksum,
    /// UDP destination port did not match the expected port.
    #[error("wrong UDP dst port: expected {expected}, got {got}")]
    WrongPort { expected: u16, got: u16 },
    /// Payload exceeds the 16-bit IP/UDP length limit.
    #[error("UDP payload too large: {0}")]
    PayloadTooLarge(usize),
    /// Source and destination `SocketAddr` have different IP families.
    #[error("src/dst IP family mismatch")]
    AddressFamilyMismatch,
}

/// Metadata extracted by [`decode_udp`].
///
/// The payload slice is `&frame[decoded.payload_offset .. decoded.payload_offset + decoded.payload_len]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedUdp {
    pub src_mac: [u8; 6],
    pub dst_mac: [u8; 6],
    pub vlan_id: Option<u16>,
    pub src: SocketAddr,
    pub dst: SocketAddr,
    pub payload_offset: usize,
    pub payload_len: usize,
}

/// Compute the RFC 791 / RFC 1071 checksum of an IPv4 header slice.
///
/// The checksum field at bytes `10..12` is treated as zero during
/// computation, so this works identically for both header generation
/// and verification (where a valid header yields the existing field).
pub fn ipv4_header_checksum(hdr: &[u8]) -> u16 {
    let mut sum = Sum16BitWords::new();
    let even_len = hdr.len() & !1;
    if even_len >= 12 {
        sum = sum.add_slice(&hdr[..10]).add_slice(&hdr[12..even_len]);
    } else {
        sum = sum.add_slice(&hdr[..even_len]);
    }
    sum.ones_complement().to_be()
}

/// Compute the RFC 768 software UDP checksum for IPv4.
///
/// Bytes `6..8` of `udp_hdr` (the checksum field) are treated as zero.
/// Per RFC 768, a computed result of `0x0000` is transmitted as
/// `0xFFFF` to distinguish it from "no checksum".
pub fn udp_checksum_v4(
    src: Ipv4Addr,
    dst: Ipv4Addr,
    udp_hdr: &[u8; UDP_HDR_LEN],
    payload: &[u8],
) -> u16 {
    UdpHeader::from_bytes(*udp_hdr)
        .calc_checksum_ipv4_raw(src.octets(), dst.octets(), payload)
        .expect("payload fits in IPv4 UDP length")
}

/// Compute the RFC 8200 mandatory software UDP checksum for IPv6.
///
/// Bytes `6..8` of `udp_hdr` (the checksum field) are treated as zero.
/// Per RFC 8200, a computed result of `0x0000` is transmitted as
/// `0xFFFF`.
pub fn udp_checksum_v6(
    src: Ipv6Addr,
    dst: Ipv6Addr,
    udp_hdr: &[u8; UDP_HDR_LEN],
    payload: &[u8],
) -> u16 {
    UdpHeader::from_bytes(*udp_hdr)
        .calc_checksum_ipv6_raw(src.octets(), dst.octets(), payload)
        .expect("payload fits in IPv6 UDP length")
}

/// Write an untagged Ethernet + IPv4 + UDP header into `out[..HDR_LEN_V4]`
/// for a payload of `payload.len()` bytes (which may already reside at
/// `out[HDR_LEN_V4..HDR_LEN_V4 + payload.len()]` when stamping headroom
/// in place).
pub fn stamp_udp_v4_header(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV4,
    dst: SocketAddrV4,
    payload: &[u8],
    compute_udp_checksum: bool,
) -> Result<(), PktError> {
    if out.len() < HDR_LEN_V4 {
        return Err(PktError::BufferTooSmall);
    }
    let udp_len = UDP_HDR_LEN
        .checked_add(payload.len())
        .ok_or(PktError::PayloadTooLarge(payload.len()))?;
    if udp_len > UDP_MAX_LEN {
        return Err(PktError::PayloadTooLarge(payload.len()));
    }

    let eth = Ethernet2Header {
        source: src_mac,
        destination: dst_mac,
        ether_type: EtherType::IPV4,
    };
    let mut ip = Ipv4Header::new(
        udp_len as u16,
        DEFAULT_TTL,
        IpNumber::UDP,
        src.ip().octets(),
        dst.ip().octets(),
    )
    .map_err(|_| PktError::PayloadTooLarge(payload.len()))?;
    ip.header_checksum = ip.calc_header_checksum();

    let udp = if compute_udp_checksum {
        UdpHeader::with_ipv4_checksum(src.port(), dst.port(), &ip, payload)
    } else {
        UdpHeader::without_ipv4_checksum(src.port(), dst.port(), payload.len())
    }
    .map_err(|_| PktError::PayloadTooLarge(payload.len()))?;

    out[..ETH_HDR_LEN].copy_from_slice(&eth.to_bytes());
    out[ETH_HDR_LEN..ETH_HDR_LEN + IPV4_HDR_LEN].copy_from_slice(&ip.to_bytes()[..IPV4_HDR_LEN]);
    out[ETH_HDR_LEN + IPV4_HDR_LEN..HDR_LEN_V4].copy_from_slice(&udp.to_bytes());
    Ok(())
}

/// Write an untagged Ethernet + IPv6 + UDP header into `out[..HDR_LEN_V6]`
/// for `payload`. Always computes the mandatory RFC 8200 UDP checksum.
pub fn stamp_udp_v6_header(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV6,
    dst: SocketAddrV6,
    payload: &[u8],
) -> Result<(), PktError> {
    if out.len() < HDR_LEN_V6 {
        return Err(PktError::BufferTooSmall);
    }
    let udp_len = UDP_HDR_LEN
        .checked_add(payload.len())
        .ok_or(PktError::PayloadTooLarge(payload.len()))?;
    if udp_len > UDP_MAX_LEN {
        return Err(PktError::PayloadTooLarge(payload.len()));
    }

    let eth = Ethernet2Header {
        source: src_mac,
        destination: dst_mac,
        ether_type: EtherType::IPV6,
    };
    let ip = Ipv6Header {
        traffic_class: 0,
        flow_label: Ipv6FlowLabel::ZERO,
        payload_length: udp_len as u16,
        next_header: IpNumber::UDP,
        hop_limit: DEFAULT_TTL,
        source: src.ip().octets(),
        destination: dst.ip().octets(),
    };
    let udp = UdpHeader::with_ipv6_checksum(src.port(), dst.port(), &ip, payload)
        .map_err(|_| PktError::PayloadTooLarge(payload.len()))?;

    out[..ETH_HDR_LEN].copy_from_slice(&eth.to_bytes());
    out[ETH_HDR_LEN..ETH_HDR_LEN + IPV6_HDR_LEN].copy_from_slice(&ip.to_bytes());
    out[ETH_HDR_LEN + IPV6_HDR_LEN..HDR_LEN_V6].copy_from_slice(&udp.to_bytes());
    Ok(())
}

/// Fold two payload slices (`header`, `body`) into `sum`, handling an odd
/// `header.len()` across the slice boundary without copying.
fn add_two_slices(mut sum: Sum16BitWords, header: &[u8], body: &[u8]) -> Sum16BitWords {
    if header.len().is_multiple_of(2) {
        sum = sum.add_slice(header);
        sum.add_slice(body)
    } else if body.is_empty() {
        sum.add_slice(header)
    } else {
        let even = header.len() - 1;
        sum = sum.add_slice(&header[..even]);
        sum = sum.add_2bytes([header[even], body[0]]);
        sum.add_slice(&body[1..])
    }
}

/// Write an untagged Ethernet + IPv4 + UDP header into `out[..HDR_LEN_V4]`
/// for a two-slice payload `(header, body)` (used by multi-buffer TX without
/// assembling a contiguous copy).
#[allow(clippy::too_many_arguments)]
pub fn stamp_udp_v4_header_slices(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV4,
    dst: SocketAddrV4,
    header: &[u8],
    body: &[u8],
    compute_udp_checksum: bool,
) -> Result<(), PktError> {
    if out.len() < HDR_LEN_V4 {
        return Err(PktError::BufferTooSmall);
    }
    let payload_len = header
        .len()
        .checked_add(body.len())
        .ok_or(PktError::PayloadTooLarge(usize::MAX))?;
    let udp_len = UDP_HDR_LEN
        .checked_add(payload_len)
        .ok_or(PktError::PayloadTooLarge(payload_len))?;
    if udp_len > UDP_MAX_LEN {
        return Err(PktError::PayloadTooLarge(payload_len));
    }

    let eth = Ethernet2Header {
        source: src_mac,
        destination: dst_mac,
        ether_type: EtherType::IPV4,
    };
    let mut ip = Ipv4Header::new(
        udp_len as u16,
        DEFAULT_TTL,
        IpNumber::UDP,
        src.ip().octets(),
        dst.ip().octets(),
    )
    .map_err(|_| PktError::PayloadTooLarge(payload_len))?;
    ip.header_checksum = ip.calc_header_checksum();

    let mut udp = UdpHeader::without_ipv4_checksum(src.port(), dst.port(), payload_len)
        .map_err(|_| PktError::PayloadTooLarge(payload_len))?;
    if compute_udp_checksum {
        let sum = Sum16BitWords::new()
            .add_4bytes(src.ip().octets())
            .add_4bytes(dst.ip().octets())
            .add_2bytes([0, IPPROTO_UDP])
            .add_2bytes((udp_len as u16).to_be_bytes())
            .add_2bytes(src.port().to_be_bytes())
            .add_2bytes(dst.port().to_be_bytes())
            .add_2bytes((udp_len as u16).to_be_bytes());
        let sum = add_two_slices(sum, header, body);
        let csum = u16::from_be(sum.ones_complement());
        udp.checksum = if csum == 0 { 0xffff } else { csum };
    }

    out[..ETH_HDR_LEN].copy_from_slice(&eth.to_bytes());
    out[ETH_HDR_LEN..ETH_HDR_LEN + IPV4_HDR_LEN].copy_from_slice(&ip.to_bytes()[..IPV4_HDR_LEN]);
    out[ETH_HDR_LEN + IPV4_HDR_LEN..HDR_LEN_V4].copy_from_slice(&udp.to_bytes());
    Ok(())
}

/// Write an untagged Ethernet + IPv6 + UDP header into `out[..HDR_LEN_V6]`
/// for a two-slice payload `(header, body)`. Always computes the mandatory
/// RFC 8200 UDP checksum.
pub fn stamp_udp_v6_header_slices(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV6,
    dst: SocketAddrV6,
    header: &[u8],
    body: &[u8],
) -> Result<(), PktError> {
    if out.len() < HDR_LEN_V6 {
        return Err(PktError::BufferTooSmall);
    }
    let payload_len = header
        .len()
        .checked_add(body.len())
        .ok_or(PktError::PayloadTooLarge(usize::MAX))?;
    let udp_len = UDP_HDR_LEN
        .checked_add(payload_len)
        .ok_or(PktError::PayloadTooLarge(payload_len))?;
    if udp_len > UDP_MAX_LEN {
        return Err(PktError::PayloadTooLarge(payload_len));
    }

    let eth = Ethernet2Header {
        source: src_mac,
        destination: dst_mac,
        ether_type: EtherType::IPV6,
    };
    let ip = Ipv6Header {
        traffic_class: 0,
        flow_label: Ipv6FlowLabel::ZERO,
        payload_length: udp_len as u16,
        next_header: IpNumber::UDP,
        hop_limit: DEFAULT_TTL,
        source: src.ip().octets(),
        destination: dst.ip().octets(),
    };
    let mut udp = UdpHeader {
        source_port: src.port(),
        destination_port: dst.port(),
        length: udp_len as u16,
        checksum: 0,
    };
    let sum = Sum16BitWords::new()
        .add_16bytes(src.ip().octets())
        .add_16bytes(dst.ip().octets())
        .add_4bytes((udp_len as u32).to_be_bytes())
        .add_2bytes([0, IPPROTO_UDP])
        .add_2bytes(src.port().to_be_bytes())
        .add_2bytes(dst.port().to_be_bytes())
        .add_2bytes((udp_len as u16).to_be_bytes());
    let sum = add_two_slices(sum, header, body);
    let csum = u16::from_be(sum.ones_complement());
    udp.checksum = if csum == 0 { 0xffff } else { csum };

    out[..ETH_HDR_LEN].copy_from_slice(&eth.to_bytes());
    out[ETH_HDR_LEN..ETH_HDR_LEN + IPV6_HDR_LEN].copy_from_slice(&ip.to_bytes());
    out[ETH_HDR_LEN + IPV6_HDR_LEN..HDR_LEN_V6].copy_from_slice(&udp.to_bytes());
    Ok(())
}

/// Encode a complete Ethernet + IPv4 + UDP frame into `out`, returning
/// the total frame length.
pub fn encode_udp_v4(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV4,
    dst: SocketAddrV4,
    payload: &[u8],
    compute_udp_checksum: bool,
) -> Result<usize, PktError> {
    let total = HDR_LEN_V4
        .checked_add(payload.len())
        .ok_or(PktError::PayloadTooLarge(payload.len()))?;
    if out.len() < total {
        return Err(PktError::BufferTooSmall);
    }
    stamp_udp_v4_header(
        out,
        src_mac,
        dst_mac,
        src,
        dst,
        payload,
        compute_udp_checksum,
    )?;
    out[HDR_LEN_V4..total].copy_from_slice(payload);
    Ok(total)
}

/// Encode a complete Ethernet + IPv6 + UDP frame into `out`, returning
/// the total frame length.
pub fn encode_udp_v6(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddrV6,
    dst: SocketAddrV6,
    payload: &[u8],
) -> Result<usize, PktError> {
    let total = HDR_LEN_V6
        .checked_add(payload.len())
        .ok_or(PktError::PayloadTooLarge(payload.len()))?;
    if out.len() < total {
        return Err(PktError::BufferTooSmall);
    }
    stamp_udp_v6_header(out, src_mac, dst_mac, src, dst, payload)?;
    out[HDR_LEN_V6..total].copy_from_slice(payload);
    Ok(total)
}

/// Encode a complete Ethernet + IPv4/IPv6 + UDP frame into `out`.
///
/// `ipv4_udp_checksum` controls whether software UDP checksums are
/// computed for IPv4 (RFC 768 allows zero). IPv6 UDP checksums are
/// always computed (mandatory per RFC 8200).
pub fn encode_udp(
    out: &mut [u8],
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    src: SocketAddr,
    dst: SocketAddr,
    payload: &[u8],
    ipv4_udp_checksum: bool,
) -> Result<usize, PktError> {
    match (src, dst) {
        (SocketAddr::V4(s), SocketAddr::V4(d)) => {
            encode_udp_v4(out, src_mac, dst_mac, s, d, payload, ipv4_udp_checksum)
        }
        (SocketAddr::V6(s), SocketAddr::V6(d)) => encode_udp_v6(out, src_mac, dst_mac, s, d, payload),
        _ => Err(PktError::AddressFamilyMismatch),
    }
}

/// Decode and validate an Ethernet + (optional 802.1Q) + IPv4/IPv6 + UDP
/// frame.
///
/// - Rejects truncated frames, non-UDP packets, fragmented IPv4 packets,
///   bad IPv4 header checksums, invalid lengths, and wrong destination
///   ports when `expected_dst_port` is `Some`.
/// - For IPv6, a zero UDP checksum is always rejected and non-zero
///   checksums are always verified (RFC 8200).
/// - For IPv4, a non-zero UDP checksum is verified when
///   `verify_ipv4_udp_checksum` is `true` (a zero checksum is permitted
///   per RFC 768).
pub fn decode_udp(
    frame: &[u8],
    expected_dst_port: Option<u16>,
    verify_ipv4_udp_checksum: bool,
) -> Result<DecodedUdp, PktError> {
    let eth = Ethernet2HeaderSlice::from_slice(frame).map_err(|_| PktError::Truncated)?;
    let src_mac = eth.source();
    let dst_mac = eth.destination();

    let mut ethertype = eth.ether_type();
    let mut l3_off = ETH_HDR_LEN;
    let mut vlan_id = None;
    if ethertype == EtherType::VLAN_TAGGED_FRAME {
        let vlan = SingleVlanHeaderSlice::from_slice(&frame[ETH_HDR_LEN..])
            .map_err(|_| PktError::Truncated)?;
        vlan_id = Some(vlan.vlan_identifier().value());
        ethertype = vlan.ether_type();
        l3_off += VLAN_TAG_LEN;
    }

    match ethertype {
        EtherType::IPV4 => decode_ipv4_udp(
            frame,
            l3_off,
            src_mac,
            dst_mac,
            vlan_id,
            expected_dst_port,
            verify_ipv4_udp_checksum,
        ),
        EtherType::IPV6 => decode_ipv6_udp(
            frame,
            l3_off,
            src_mac,
            dst_mac,
            vlan_id,
            expected_dst_port,
        ),
        other => Err(PktError::UnsupportedEtherType(other.0)),
    }
}

fn decode_ipv4_udp(
    frame: &[u8],
    l3_off: usize,
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    vlan_id: Option<u16>,
    expected_dst_port: Option<u16>,
    verify_udp_checksum: bool,
) -> Result<DecodedUdp, PktError> {
    let ip_bytes = &frame[l3_off..];
    let ip = Ipv4HeaderSlice::from_slice(ip_bytes).map_err(|e| match e {
        ipv4::HeaderSliceError::Len(len_err) => {
            if ip_bytes.len() >= IPV4_HDR_LEN {
                PktError::InvalidIhl(len_err.required_len)
            } else {
                PktError::Truncated
            }
        }
        ipv4::HeaderSliceError::Content(ipv4::HeaderError::UnexpectedVersion {
            version_number,
        }) => PktError::InvalidIpVersion(version_number),
        ipv4::HeaderSliceError::Content(ipv4::HeaderError::HeaderLengthSmallerThanHeader {
            ihl,
        }) => PktError::InvalidIhl((ihl as usize) * 4),
    })?;

    let ihl = (ip.ihl() as usize) * 4;
    let total_len = ip.total_len() as usize;
    if total_len < ihl || l3_off + total_len > frame.len() {
        return Err(PktError::InvalidTotalLength(total_len));
    }
    if ip.is_fragmenting_payload() {
        return Err(PktError::Fragmented);
    }
    if ip.protocol() != IpNumber::UDP {
        return Err(PktError::NotUdp(ip.protocol().0));
    }
    if ip.header_checksum() != ip.to_header().calc_header_checksum() {
        return Err(PktError::BadIpv4Checksum);
    }

    let l4_off = l3_off + ihl;
    let ip_payload_len = total_len - ihl;
    let udp = UdpHeaderSlice::from_slice(&frame[l4_off..l4_off + ip_payload_len])
        .map_err(|_| PktError::Truncated)?;
    let udp_len = udp.length() as usize;
    if udp_len < UDP_HDR_LEN || udp_len > ip_payload_len {
        return Err(PktError::InvalidUdpLength(udp_len));
    }
    let dst_port = udp.destination_port();
    if let Some(expected) = expected_dst_port {
        if dst_port != expected {
            return Err(PktError::WrongPort {
                expected,
                got: dst_port,
            });
        }
    }

    let payload_offset = l4_off + UDP_HDR_LEN;
    let payload_len = udp_len - UDP_HDR_LEN;
    let payload = &frame[payload_offset..payload_offset + payload_len];
    let got_udp_csum = udp.checksum();
    if verify_udp_checksum && got_udp_csum != 0 {
        let want_udp_csum = udp
            .to_header()
            .calc_checksum_ipv4_raw(ip.source(), ip.destination(), payload)
            .map_err(|_| PktError::PayloadTooLarge(payload_len))?;
        if got_udp_csum != want_udp_csum {
            return Err(PktError::BadUdpChecksum);
        }
    }

    Ok(DecodedUdp {
        src_mac,
        dst_mac,
        vlan_id,
        src: SocketAddr::new(IpAddr::V4(ip.source_addr()), udp.source_port()),
        dst: SocketAddr::new(IpAddr::V4(ip.destination_addr()), dst_port),
        payload_offset,
        payload_len,
    })
}

fn decode_ipv6_udp(
    frame: &[u8],
    l3_off: usize,
    src_mac: [u8; 6],
    dst_mac: [u8; 6],
    vlan_id: Option<u16>,
    expected_dst_port: Option<u16>,
) -> Result<DecodedUdp, PktError> {
    let ip = Ipv6HeaderSlice::from_slice(&frame[l3_off..]).map_err(|e| match e {
        ipv6::HeaderSliceError::Len(_) => PktError::Truncated,
        ipv6::HeaderSliceError::Content(ipv6::HeaderError::UnexpectedVersion {
            version_number,
        }) => PktError::InvalidIpVersion(version_number),
    })?;

    let ip_payload_len = ip.payload_length() as usize;
    if l3_off + IPV6_HDR_LEN + ip_payload_len > frame.len() {
        return Err(PktError::InvalidTotalLength(IPV6_HDR_LEN + ip_payload_len));
    }
    if ip.next_header() != IpNumber::UDP {
        return Err(PktError::NotUdp(ip.next_header().0));
    }

    let l4_off = l3_off + IPV6_HDR_LEN;
    let udp = UdpHeaderSlice::from_slice(&frame[l4_off..l4_off + ip_payload_len])
        .map_err(|_| PktError::Truncated)?;
    let udp_len = udp.length() as usize;
    if udp_len < UDP_HDR_LEN || udp_len > ip_payload_len {
        return Err(PktError::InvalidUdpLength(udp_len));
    }
    let dst_port = udp.destination_port();
    if let Some(expected) = expected_dst_port {
        if dst_port != expected {
            return Err(PktError::WrongPort {
                expected,
                got: dst_port,
            });
        }
    }
    let got_udp_csum = udp.checksum();
    if got_udp_csum == 0 {
        return Err(PktError::MissingIpv6UdpChecksum);
    }

    let payload_offset = l4_off + UDP_HDR_LEN;
    let payload_len = udp_len - UDP_HDR_LEN;
    let payload = &frame[payload_offset..payload_offset + payload_len];
    let want_udp_csum = udp
        .to_header()
        .calc_checksum_ipv6_raw(ip.source(), ip.destination(), payload)
        .map_err(|_| PktError::PayloadTooLarge(payload_len))?;
    if got_udp_csum != want_udp_csum {
        return Err(PktError::BadUdpChecksum);
    }

    Ok(DecodedUdp {
        src_mac,
        dst_mac,
        vlan_id,
        src: SocketAddr::new(IpAddr::V6(ip.source_addr()), udp.source_port()),
        dst: SocketAddr::new(IpAddr::V6(ip.destination_addr()), dst_port),
        payload_offset,
        payload_len,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRC_MAC: [u8; 6] = [0x02, 0x00, 0x00, 0x00, 0x00, 0x01];
    const DST_MAC: [u8; 6] = [0x02, 0x00, 0x00, 0x00, 0x00, 0x02];

    fn v4_pair() -> (SocketAddrV4, SocketAddrV4) {
        (
            SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 40001),
            SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 9000),
        )
    }

    fn v6_pair() -> (SocketAddrV6, SocketAddrV6) {
        (
            SocketAddrV6::new(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1), 40001, 0, 0),
            SocketAddrV6::new(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2), 9000, 0, 0),
        )
    }

    #[test]
    fn ipv4_header_checksum_matches_rfc_example() {
        // Classic RFC 1071 / Wikipedia IPv4 header example:
        // 4500 0073 0000 4000 4011 b861 c0a8 0001 c0a8 00c7
        let hdr: [u8; 20] = [
            0x45, 0x00, 0x00, 0x73, 0x00, 0x00, 0x40, 0x00, 0x40, 0x11, 0xb8, 0x61, 0xc0, 0xa8,
            0x00, 0x01, 0xc0, 0xa8, 0x00, 0xc7,
        ];
        assert_eq!(ipv4_header_checksum(&hdr), 0xb861);
    }

    #[test]
    fn ipv4_round_trip_with_and_without_udp_checksum() {
        let (src, dst) = v4_pair();
        let payload = b"hello shinkansen over af_xdp";
        let mut buf = [0u8; 256];

        // With UDP checksum enabled.
        let n = encode_udp_v4(&mut buf, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();
        assert_eq!(n, HDR_LEN_V4 + payload.len());
        let udp_csum = u16::from_be_bytes([buf[40], buf[41]]);
        assert_ne!(udp_csum, 0);

        let dec = decode_udp(&buf[..n], Some(9000), true).unwrap();
        assert_eq!(dec.src_mac, SRC_MAC);
        assert_eq!(dec.dst_mac, DST_MAC);
        assert_eq!(dec.vlan_id, None);
        assert_eq!(dec.src, SocketAddr::V4(src));
        assert_eq!(dec.dst, SocketAddr::V4(dst));
        assert_eq!(dec.payload_offset, HDR_LEN_V4);
        assert_eq!(dec.payload_len, payload.len());
        assert_eq!(
            &buf[dec.payload_offset..dec.payload_offset + dec.payload_len],
            payload
        );

        // Corrupt a payload byte -> rejected when verify is true.
        let mut corrupt = buf;
        corrupt[HDR_LEN_V4] ^= 0x01;
        assert_eq!(
            decode_udp(&corrupt[..n], Some(9000), true),
            Err(PktError::BadUdpChecksum)
        );
        // Accepted when verify is false.
        assert!(decode_udp(&corrupt[..n], Some(9000), false).is_ok());

        // With zero UDP checksum (RFC 768 optional on IPv4).
        let n0 = encode_udp_v4(&mut buf, SRC_MAC, DST_MAC, src, dst, payload, false).unwrap();
        assert_eq!(u16::from_be_bytes([buf[40], buf[41]]), 0);
        let dec0 = decode_udp(&buf[..n0], Some(9000), true).unwrap();
        assert_eq!(
            &buf[dec0.payload_offset..dec0.payload_offset + dec0.payload_len],
            payload
        );
    }

    #[test]
    fn ipv4_odd_length_payload_checksum_round_trips() {
        let (src, dst) = v4_pair();
        let payload = b"odd"; // 3 bytes exercises trailing-byte path
        let mut buf = [0u8; 128];
        let n = encode_udp_v4(&mut buf, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();
        let dec = decode_udp(&buf[..n], Some(9000), true).unwrap();
        assert_eq!(
            &buf[dec.payload_offset..dec.payload_offset + dec.payload_len],
            payload
        );
    }

    #[test]
    fn ipv6_round_trip_and_mandatory_checksum() {
        let (src, dst) = v6_pair();
        let payload = b"ipv6 payload bytes!";
        let mut buf = [0u8; 256];
        let n = encode_udp_v6(&mut buf, SRC_MAC, DST_MAC, src, dst, payload).unwrap();
        assert_eq!(n, HDR_LEN_V6 + payload.len());
        let dec = decode_udp(&buf[..n], Some(9000), false).unwrap();
        assert_eq!(dec.src_mac, SRC_MAC);
        assert_eq!(dec.dst_mac, DST_MAC);
        assert_eq!(dec.src, SocketAddr::V6(src));
        assert_eq!(dec.dst, SocketAddr::V6(dst));
        assert_eq!(dec.payload_offset, HDR_LEN_V6);
        assert_eq!(dec.payload_len, payload.len());
        assert_eq!(
            &buf[dec.payload_offset..dec.payload_offset + dec.payload_len],
            payload
        );

        // Zero UDP checksum on IPv6 must always fail even when verify_ipv4_udp_checksum is false.
        let mut zero_csum = buf;
        zero_csum[HDR_LEN_V6 - 2] = 0;
        zero_csum[HDR_LEN_V6 - 1] = 0;
        assert_eq!(
            decode_udp(&zero_csum[..n], Some(9000), false),
            Err(PktError::MissingIpv6UdpChecksum)
        );

        // Bad UDP checksum on IPv6 must always fail.
        let mut bad_csum = buf;
        bad_csum[HDR_LEN_V6] ^= 0x80;
        assert_eq!(
            decode_udp(&bad_csum[..n], Some(9000), false),
            Err(PktError::BadUdpChecksum)
        );
    }

    #[test]
    fn vlan_8021q_ipv4_frame_decodes() {
        let (src, dst) = v4_pair();
        let payload = b"vlan";
        let mut inner = [0u8; 128];
        let n = encode_udp_v4(&mut inner, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();

        let mut tagged = [0u8; 132];
        tagged[0..12].copy_from_slice(&inner[0..12]);
        tagged[12..14].copy_from_slice(&ETH_P_8021Q.to_be_bytes());
        tagged[14..16].copy_from_slice(&42u16.to_be_bytes()); // VLAN ID 42
        tagged[16..n + 4].copy_from_slice(&inner[12..n]);

        let dec = decode_udp(&tagged[..n + 4], Some(9000), true).unwrap();
        assert_eq!(dec.vlan_id, Some(42));
        assert_eq!(dec.payload_offset, HDR_LEN_V4 + VLAN_TAG_LEN);
        assert_eq!(
            &tagged[dec.payload_offset..dec.payload_offset + dec.payload_len],
            payload
        );
    }

    #[test]
    fn ipv4_options_ihl_gt_5_decodes() {
        let (src, dst) = v4_pair();
        let payload = b"opts";
        let mut base = [0u8; 128];
        let n = encode_udp_v4(&mut base, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();

        // Insert 4 bytes of NOP IPv4 options (IHL = 6, 24-byte header).
        let mut frame = [0u8; 132];
        frame[..ETH_HDR_LEN + IPV4_HDR_LEN].copy_from_slice(&base[..ETH_HDR_LEN + IPV4_HDR_LEN]);
        frame[ETH_HDR_LEN] = 0x46; // version 4, IHL 6
        let total_len = (24 + UDP_HDR_LEN + payload.len()) as u16;
        frame[ETH_HDR_LEN + 2..ETH_HDR_LEN + 4].copy_from_slice(&total_len.to_be_bytes());
        frame[ETH_HDR_LEN + IPV4_HDR_LEN..ETH_HDR_LEN + 24].copy_from_slice(&[0x01; 4]);
        let ip_csum = ipv4_header_checksum(&frame[ETH_HDR_LEN..ETH_HDR_LEN + 24]);
        frame[ETH_HDR_LEN + 10..ETH_HDR_LEN + 12].copy_from_slice(&ip_csum.to_be_bytes());
        frame[ETH_HDR_LEN + 24..n + 4].copy_from_slice(&base[ETH_HDR_LEN + IPV4_HDR_LEN..n]);

        let dec = decode_udp(&frame[..n + 4], Some(9000), true).unwrap();
        assert_eq!(dec.payload_offset, HDR_LEN_V4 + 4);
        assert_eq!(dec.payload_len, payload.len());
        assert_eq!(
            &frame[dec.payload_offset..dec.payload_offset + dec.payload_len],
            payload
        );
    }

    #[test]
    fn malformed_and_wrong_port_packets_are_rejected() {
        let (src, dst) = v4_pair();
        let payload = b"data";
        let mut buf = [0u8; 128];
        let n = encode_udp_v4(&mut buf, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();

        // Wrong port.
        assert_eq!(
            decode_udp(&buf[..n], Some(9001), true),
            Err(PktError::WrongPort {
                expected: 9001,
                got: 9000,
            })
        );

        // Truncated at every header boundary.
        assert_eq!(decode_udp(&buf[..13], None, true), Err(PktError::Truncated));
        assert_eq!(decode_udp(&buf[..30], None, true), Err(PktError::Truncated));
        assert_eq!(
            decode_udp(&buf[..n - 1], None, true),
            Err(PktError::InvalidTotalLength(
                IPV4_HDR_LEN + UDP_HDR_LEN + payload.len()
            ))
        );

        // Unsupported EtherType (ARP).
        let mut arp = buf;
        arp[12..14].copy_from_slice(&0x0806u16.to_be_bytes());
        assert_eq!(
            decode_udp(&arp[..n], None, true),
            Err(PktError::UnsupportedEtherType(0x0806))
        );

        // Non-UDP protocol (TCP = 6), with updated IPv4 checksum.
        let mut tcp = buf;
        tcp[ETH_HDR_LEN + 9] = 6;
        let ip_csum = ipv4_header_checksum(&tcp[ETH_HDR_LEN..ETH_HDR_LEN + IPV4_HDR_LEN]);
        tcp[ETH_HDR_LEN + 10..ETH_HDR_LEN + 12].copy_from_slice(&ip_csum.to_be_bytes());
        assert_eq!(decode_udp(&tcp[..n], None, true), Err(PktError::NotUdp(6)));

        // Fragmented IPv4 packet.
        let mut frag = buf;
        frag[ETH_HDR_LEN + 6..ETH_HDR_LEN + 8].copy_from_slice(&0x2000u16.to_be_bytes());
        assert_eq!(decode_udp(&frag[..n], None, true), Err(PktError::Fragmented));

        // Bad IPv4 header checksum.
        let mut bad_ip = buf;
        bad_ip[ETH_HDR_LEN + 10] ^= 0xFF;
        assert_eq!(
            decode_udp(&bad_ip[..n], None, true),
            Err(PktError::BadIpv4Checksum)
        );

        // Invalid IHL (< 20).
        let mut bad_ihl = buf;
        bad_ihl[ETH_HDR_LEN] = 0x44;
        assert_eq!(
            decode_udp(&bad_ihl[..n], None, true),
            Err(PktError::InvalidIhl(16))
        );

        // Wrong IP version.
        let mut bad_ver = buf;
        bad_ver[ETH_HDR_LEN] = 0x65;
        assert_eq!(
            decode_udp(&bad_ver[..n], None, true),
            Err(PktError::InvalidIpVersion(6))
        );

        // Invalid UDP length (< 8).
        let mut bad_udp_len = buf;
        bad_udp_len[ETH_HDR_LEN + IPV4_HDR_LEN + 4..ETH_HDR_LEN + IPV4_HDR_LEN + 6]
            .copy_from_slice(&4u16.to_be_bytes());
        assert_eq!(
            decode_udp(&bad_udp_len[..n], None, true),
            Err(PktError::InvalidUdpLength(4))
        );
    }

    #[test]
    fn encode_rejects_mismatched_families_and_small_buffers() {
        let (v4_src, v4_dst) = v4_pair();
        let (_, v6_dst) = v6_pair();
        let mut small = [0u8; 16];
        assert_eq!(
            encode_udp_v4(&mut small, SRC_MAC, DST_MAC, v4_src, v4_dst, b"hi", true),
            Err(PktError::BufferTooSmall)
        );
        let mut buf = [0u8; 128];
        assert_eq!(
            encode_udp(
                &mut buf,
                SRC_MAC,
                DST_MAC,
                SocketAddr::V4(v4_src),
                SocketAddr::V6(v6_dst),
                b"hi",
                true,
            ),
            Err(PktError::AddressFamilyMismatch)
        );
    }

    #[test]
    fn stamp_header_in_place_matches_encode() {
        let (src, dst) = v4_pair();
        let payload = b"in-place headroom test";
        let mut encoded = [0u8; 128];
        let n = encode_udp_v4(&mut encoded, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();

        let mut in_place = [0u8; 128];
        in_place[HDR_LEN_V4..n].copy_from_slice(payload);
        stamp_udp_v4_header(&mut in_place, SRC_MAC, DST_MAC, src, dst, payload, true).unwrap();
        assert_eq!(&in_place[..n], &encoded[..n]);
    }

    #[test]
    fn stamp_header_slices_matches_contiguous_even_and_odd() {
        let (v4_src, v4_dst) = v4_pair();
        let (v6_src, v6_dst) = v6_pair();
        for (hdr, body) in [
            (&b"even-hdr"[..], &b"body-12345"[..]),
            (&b"odd-hdr"[..], &b"body-123456"[..]),
            (&b"only-odd!"[..], &b""[..]),
        ] {
            let mut full = Vec::new();
            full.extend_from_slice(hdr);
            full.extend_from_slice(body);

            for csum in [true, false] {
                let mut ref_hdr = [0u8; HDR_LEN_V4];
                let mut sl_hdr = [0u8; HDR_LEN_V4];
                stamp_udp_v4_header(&mut ref_hdr, SRC_MAC, DST_MAC, v4_src, v4_dst, &full, csum)
                    .unwrap();
                stamp_udp_v4_header_slices(
                    &mut sl_hdr,
                    SRC_MAC,
                    DST_MAC,
                    v4_src,
                    v4_dst,
                    hdr,
                    body,
                    csum,
                )
                .unwrap();
                assert_eq!(sl_hdr, ref_hdr);
            }

            let mut ref6 = [0u8; HDR_LEN_V6];
            let mut sl6 = [0u8; HDR_LEN_V6];
            stamp_udp_v6_header(&mut ref6, SRC_MAC, DST_MAC, v6_src, v6_dst, &full).unwrap();
            stamp_udp_v6_header_slices(&mut sl6, SRC_MAC, DST_MAC, v6_src, v6_dst, hdr, body)
                .unwrap();
            assert_eq!(sl6, ref6);
        }
    }
}

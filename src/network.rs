//! Bounded, framed RPC transport for Raft nodes.
//!
//! The in-process Cluster driver remains deterministic and calls handlers
//! directly. TcpTransport provides real point-to-point RPC and serve_once
//! provides the server side for embedding in a node event loop. The wire
//! protocol is versioned and length-prefixed; it is intended for trusted
//! private networks, not direct exposure to the public internet.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use crate::raft::{
    AppendEntriesArgs, AppendEntriesReply, LogEntry, NodeId, RaftNode, RequestVoteArgs,
    RequestVoteReply,
};

const MAGIC: &[u8; 4] = b"QDB1";
const MAX_FRAME: usize = 16 * 1024 * 1024;
const MAX_ENTRIES: usize = 65_536;
const RPC_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone)]
pub enum RpcRequest {
    RequestVote(RequestVoteArgs),
    AppendEntries(AppendEntriesArgs),
}

#[derive(Debug, Clone)]
pub enum RpcReply {
    RequestVote(RequestVoteReply),
    AppendEntries(AppendEntriesReply),
}

/// Abstraction over sending a Raft RPC to a peer.
pub trait Transport {
    fn send(&self, to: NodeId, req: RpcRequest) -> Result<RpcReply, TransportError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    Timeout,
    Unreachable,
    Protocol,
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Timeout => "Raft RPC timed out",
            Self::Unreachable => "Raft peer is unreachable",
            Self::Protocol => "invalid or unsupported Raft RPC frame",
        })
    }
}

impl std::error::Error for TransportError {}

pub struct TcpTransport {
    /// Numeric socket addresses, for example 127.0.0.1:7001.
    pub peer_addrs: HashMap<NodeId, String>,
}

impl TcpTransport {
    pub fn new(peer_addrs: HashMap<NodeId, String>) -> Self {
        Self { peer_addrs }
    }

    /// Accept and process one RPC. Call this from the node's listener loop.
    pub fn serve_once(
        listener: &TcpListener,
        node: &mut RaftNode,
    ) -> Result<(), TransportError> {
        let (mut stream, _) = listener.accept().map_err(map_io_error)?;
        configure_stream(&stream).map_err(map_io_error)?;
        let request = read_request(&mut stream)?;
        let reply = match request {
            RpcRequest::RequestVote(args) => {
                RpcReply::RequestVote(node.handle_request_vote(args))
            }
            RpcRequest::AppendEntries(args) => {
                RpcReply::AppendEntries(node.handle_append_entries(args))
            }
        };
        write_reply(&mut stream, &reply)?;
        Ok(())
    }
}

impl Transport for TcpTransport {
    fn send(&self, to: NodeId, req: RpcRequest) -> Result<RpcReply, TransportError> {
        let address = self.peer_addrs.get(&to).ok_or(TransportError::Unreachable)?;
        let address: SocketAddr = address.parse().map_err(|_| TransportError::Protocol)?;
        let mut stream =
            TcpStream::connect_timeout(&address, RPC_TIMEOUT).map_err(map_io_error)?;
        configure_stream(&stream).map_err(map_io_error)?;
        write_request(&mut stream, &req)?;
        read_reply(&mut stream)
    }
}

fn configure_stream(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(RPC_TIMEOUT))?;
    stream.set_write_timeout(Some(RPC_TIMEOUT))?;
    Ok(())
}

fn map_io_error(error: io::Error) -> TransportError {
    match error.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => TransportError::Timeout,
        _ => TransportError::Unreachable,
    }
}

fn protocol_error() -> TransportError {
    TransportError::Protocol
}

fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<(), TransportError> {
    if payload.is_empty() || payload.len() > MAX_FRAME {
        return Err(TransportError::Protocol);
    }
    let length = u32::try_from(payload.len()).map_err(|_| TransportError::Protocol)?;
    stream.write_all(&length.to_be_bytes()).map_err(map_io_error)?;
    stream.write_all(payload).map_err(map_io_error)
}

fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>, TransportError> {
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).map_err(map_io_error)?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > MAX_FRAME {
        return Err(TransportError::Protocol);
    }
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(length)
        .map_err(|_| TransportError::Protocol)?;
    payload.resize(length, 0);
    stream.read_exact(&mut payload).map_err(map_io_error)?;
    Ok(payload)
}

fn put_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn take<'a>(input: &'a [u8], offset: &mut usize, count: usize) -> Result<&'a [u8], TransportError> {
    let end = offset.checked_add(count).ok_or(TransportError::Protocol)?;
    let bytes = input.get(*offset..end).ok_or(TransportError::Protocol)?;
    *offset = end;
    Ok(bytes)
}

fn take_u8(input: &[u8], offset: &mut usize) -> Result<u8, TransportError> {
    Ok(take(input, offset, 1)?[0])
}

fn take_u32(input: &[u8], offset: &mut usize) -> Result<u32, TransportError> {
    let bytes: [u8; 4] = take(input, offset, 4)?
        .try_into()
        .map_err(|_| TransportError::Protocol)?;
    Ok(u32::from_be_bytes(bytes))
}

fn take_u64(input: &[u8], offset: &mut usize) -> Result<u64, TransportError> {
    let bytes: [u8; 8] = take(input, offset, 8)?
        .try_into()
        .map_err(|_| TransportError::Protocol)?;
    Ok(u64::from_be_bytes(bytes))
}

fn header(tag: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(MAGIC);
    put_u8(&mut out, tag);
    out
}

fn encode_request(request: &RpcRequest) -> Result<Vec<u8>, TransportError> {
    let out = match request {
        RpcRequest::RequestVote(args) => {
            let mut out = header(1);
            put_u64(&mut out, args.term);
            put_u64(&mut out, args.candidate_id);
            put_u64(&mut out, args.last_log_index);
            put_u64(&mut out, args.last_log_term);
            out
        }
        RpcRequest::AppendEntries(args) => {
            if args.entries.len() > MAX_ENTRIES {
                return Err(TransportError::Protocol);
            }
            let mut out = header(2);
            put_u64(&mut out, args.term);
            put_u64(&mut out, args.leader_id);
            put_u64(&mut out, args.prev_log_index);
            put_u64(&mut out, args.prev_log_term);
            put_u64(&mut out, args.leader_commit);
            put_u32(
                &mut out,
                u32::try_from(args.entries.len()).map_err(|_| TransportError::Protocol)?,
            );
            for entry in &args.entries {
                put_u64(&mut out, entry.term);
                put_u64(&mut out, entry.index);
                let command_len = u32::try_from(entry.command.len())
                    .map_err(|_| TransportError::Protocol)?;
                let additional = 20usize
                    .checked_add(entry.command.len())
                    .ok_or(TransportError::Protocol)?;
                let next_len = out
                    .len()
                    .checked_add(additional)
                    .filter(|length| *length <= MAX_FRAME)
                    .ok_or(TransportError::Protocol)?;
                out.try_reserve(additional)
                    .map_err(|_| TransportError::Protocol)?;
                put_u32(&mut out, command_len);
                out.extend_from_slice(&entry.command);
                debug_assert_eq!(out.len(), next_len);
            }
            out
        }
    };
    if out.len() > MAX_FRAME {
        return Err(TransportError::Protocol);
    }
    Ok(out)
}

fn decode_request(input: &[u8]) -> Result<RpcRequest, TransportError> {
    if input.len() < 5 || &input[..4] != MAGIC {
        return Err(TransportError::Protocol);
    }
    let mut offset = 5;
    let request = match input[4] {
        1 => RpcRequest::RequestVote(RequestVoteArgs {
            term: take_u64(input, &mut offset)?,
            candidate_id: take_u64(input, &mut offset)?,
            last_log_index: take_u64(input, &mut offset)?,
            last_log_term: take_u64(input, &mut offset)?,
        }),
        2 => {
            let term = take_u64(input, &mut offset)?;
            let leader_id = take_u64(input, &mut offset)?;
            let prev_log_index = take_u64(input, &mut offset)?;
            let prev_log_term = take_u64(input, &mut offset)?;
            let leader_commit = take_u64(input, &mut offset)?;
            let count = take_u32(input, &mut offset)? as usize;
            if count > MAX_ENTRIES {
                return Err(TransportError::Protocol);
            }
            let mut entries = Vec::new();
            entries
                .try_reserve_exact(count)
                .map_err(|_| TransportError::Protocol)?;
            for _ in 0..count {
                let entry_term = take_u64(input, &mut offset)?;
                let index = take_u64(input, &mut offset)?;
                let command_len = take_u32(input, &mut offset)? as usize;
                if command_len > MAX_FRAME {
                    return Err(TransportError::Protocol);
                }
                let command_bytes = take(input, &mut offset, command_len)?;
                let mut command = Vec::new();
                command
                    .try_reserve_exact(command_len)
                    .map_err(|_| TransportError::Protocol)?;
                command.extend_from_slice(command_bytes);
                entries.push(LogEntry {
                    term: entry_term,
                    index,
                    command,
                });
            }
            RpcRequest::AppendEntries(AppendEntriesArgs {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            })
        }
        _ => return Err(TransportError::Protocol),
    };
    if offset != input.len() {
        return Err(TransportError::Protocol);
    }
    Ok(request)
}

fn encode_reply(reply: &RpcReply) -> Vec<u8> {
    match reply {
        RpcReply::RequestVote(reply) => {
            let mut out = header(0x81);
            put_u64(&mut out, reply.term);
            put_u8(&mut out, u8::from(reply.vote_granted));
            out
        }
        RpcReply::AppendEntries(reply) => {
            let mut out = header(0x82);
            put_u64(&mut out, reply.term);
            put_u8(&mut out, u8::from(reply.success));
            match reply.conflict_index {
                Some(index) => {
                    put_u8(&mut out, 1);
                    put_u64(&mut out, index);
                }
                None => put_u8(&mut out, 0),
            }
            out
        }
    }
}

fn decode_reply(input: &[u8]) -> Result<RpcReply, TransportError> {
    if input.len() < 5 || &input[..4] != MAGIC {
        return Err(TransportError::Protocol);
    }
    let mut offset = 5;
    let reply = match input[4] {
        0x81 => {
            let term = take_u64(input, &mut offset)?;
            let vote_granted = match take_u8(input, &mut offset)? {
                0 => false,
                1 => true,
                _ => return Err(TransportError::Protocol),
            };
            RpcReply::RequestVote(RequestVoteReply { term, vote_granted })
        }
        0x82 => {
            let term = take_u64(input, &mut offset)?;
            let success = match take_u8(input, &mut offset)? {
                0 => false,
                1 => true,
                _ => return Err(TransportError::Protocol),
            };
            let has_conflict = take_u8(input, &mut offset)?;
            let conflict_index = match has_conflict {
                0 => None,
                1 => Some(take_u64(input, &mut offset)?),
                _ => return Err(TransportError::Protocol),
            };
            RpcReply::AppendEntries(AppendEntriesReply {
                term,
                success,
                conflict_index,
            })
        }
        _ => return Err(TransportError::Protocol),
    };
    if offset != input.len() {
        return Err(TransportError::Protocol);
    }
    Ok(reply)
}

fn write_request(stream: &mut TcpStream, request: &RpcRequest) -> Result<(), TransportError> {
    write_frame(stream, &encode_request(request)?)
}

fn read_request(stream: &mut TcpStream) -> Result<RpcRequest, TransportError> {
    decode_request(&read_frame(stream)?)
}

fn write_reply(stream: &mut TcpStream, reply: &RpcReply) -> Result<(), TransportError> {
    write_frame(stream, &encode_reply(reply))
}

fn read_reply(stream: &mut TcpStream) -> Result<RpcReply, TransportError> {
    decode_reply(&read_frame(stream)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn tcp_request_vote_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let mut node = RaftNode::new(2, vec![1], Duration::from_millis(150));
            TcpTransport::serve_once(&listener, &mut node).unwrap();
            node.current_term
        });

        let transport = TcpTransport::new(HashMap::from([(2, address)]));
        let reply = transport
            .send(
                2,
                RpcRequest::RequestVote(RequestVoteArgs {
                    term: 1,
                    candidate_id: 1,
                    last_log_index: 0,
                    last_log_term: 0,
                }),
            )
            .unwrap();
        assert!(matches!(
            reply,
            RpcReply::RequestVote(RequestVoteReply {
                term: 1,
                vote_granted: true
            })
        ));
        assert_eq!(server.join().unwrap(), 1);
    }

    #[test]
    fn tcp_append_entries_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let mut node = RaftNode::new(2, vec![1], Duration::from_millis(150));
            TcpTransport::serve_once(&listener, &mut node).unwrap();
            node.last_index()
        });

        let transport = TcpTransport::new(HashMap::from([(2, address)]));
        let reply = transport
            .send(
                2,
                RpcRequest::AppendEntries(AppendEntriesArgs {
                    term: 1,
                    leader_id: 1,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![LogEntry {
                        term: 1,
                        index: 1,
                        command: b"committed-command".to_vec(),
                    }],
                    leader_commit: 0,
                }),
            )
            .unwrap();
        assert!(matches!(
            reply,
            RpcReply::AppendEntries(AppendEntriesReply {
                term: 1,
                success: true,
                conflict_index: None
            })
        ));
        assert_eq!(server.join().unwrap(), 1);
    }

    #[test]
    fn malformed_frames_are_rejected() {
        assert!(matches!(decode_request(b"bad!!"), Err(TransportError::Protocol)));
        assert!(matches!(decode_reply(b"bad!!"), Err(TransportError::Protocol)));
    }
}

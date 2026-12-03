use anyhow::{bail, Context, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::messages::{ChunkData, Message};

/// Maximum permitted frame size (16 MiB + protocol overhead).
pub const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024 + 64 * 1024;

const BINARY_CHUNK_TAG: u8 = 0x01;

/// Encodes a [`Message`] into frame payload bytes.
/// Control messages are JSON (starting with `{`); `ChunkData` uses a compact binary layout
/// so 1 MiB chunk payloads avoid ~4x JSON array expansion overhead.
pub fn encode_message(message: &Message) -> Result<Vec<u8>> {
    match message {
        Message::ChunkData(chunk) => {
            let tid_bytes = chunk.transfer_id.as_bytes();
            let hash_bytes = chunk.chunk_hash.as_bytes();
            if tid_bytes.len() > u16::MAX as usize || hash_bytes.len() > u16::MAX as usize {
                bail!("chunk metadata field exceeds u16 length");
            }
            if chunk.payload.len() > u32::MAX as usize {
                bail!("chunk payload exceeds u32 length");
            }
            let total =
                1 + 2 + tid_bytes.len() + 8 + 2 + hash_bytes.len() + 4 + chunk.payload.len();
            if total > MAX_FRAME_SIZE {
                bail!("frame is too large: {total}");
            }
            let mut buf = Vec::with_capacity(total);
            buf.push(BINARY_CHUNK_TAG);
            buf.extend_from_slice(&(tid_bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(tid_bytes);
            buf.extend_from_slice(&chunk.chunk_id.to_be_bytes());
            buf.extend_from_slice(&(hash_bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(hash_bytes);
            buf.extend_from_slice(&(chunk.payload.len() as u32).to_be_bytes());
            buf.extend_from_slice(&chunk.payload);
            Ok(buf)
        }
        other => {
            let frame = serde_json::to_vec(other).context("encode protocol message")?;
            if frame.len() > MAX_FRAME_SIZE {
                bail!("frame is too large: {}", frame.len());
            }
            Ok(frame)
        }
    }
}

/// Decodes a [`Message`] from raw frame payload bytes.
pub fn decode_message(frame: &[u8]) -> Result<Message> {
    if frame.is_empty() {
        bail!("empty protocol frame");
    }

    if frame[0] == BINARY_CHUNK_TAG {
        return decode_binary_chunk(&frame[1..]);
    }

    serde_json::from_slice(frame).context("decode protocol message")
}

fn decode_binary_chunk(mut data: &[u8]) -> Result<Message> {
    let tid_len = take_u16(&mut data)? as usize;
    let transfer_id = std::str::from_utf8(take_slice(&mut data, tid_len)?)
        .context("invalid utf-8 in transfer_id")?
        .to_owned();
    let chunk_id = take_u64(&mut data)?;
    let hash_len = take_u16(&mut data)? as usize;
    let chunk_hash = std::str::from_utf8(take_slice(&mut data, hash_len)?)
        .context("invalid utf-8 in chunk_hash")?
        .to_owned();
    let payload_len = take_u32(&mut data)? as usize;
    let payload = take_slice(&mut data, payload_len)?.to_vec();

    if !data.is_empty() {
        bail!("trailing bytes in binary ChunkData frame: {}", data.len());
    }

    Ok(Message::ChunkData(ChunkData {
        transfer_id,
        chunk_id,
        chunk_hash,
        payload,
    }))
}

fn take_slice<'a>(data: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if data.len() < len {
        bail!("truncated binary ChunkData frame");
    }
    let (head, tail) = data.split_at(len);
    *data = tail;
    Ok(head)
}

fn take_u16(data: &mut &[u8]) -> Result<u16> {
    let bytes = take_slice(data, 2)?;
    Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
}

fn take_u32(data: &mut &[u8]) -> Result<u32> {
    let bytes = take_slice(data, 4)?;
    Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn take_u64(data: &mut &[u8]) -> Result<u64> {
    let bytes = take_slice(data, 8)?;
    Ok(u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

pub async fn read_raw_frame<R>(reader: &mut R) -> Result<Vec<u8>>
where
    R: AsyncRead + Unpin,
{
    let frame_size = reader.read_u32().await.context("read frame length")? as usize;
    if frame_size == 0 || frame_size > MAX_FRAME_SIZE {
        bail!("invalid frame length: {frame_size}");
    }

    let mut frame = vec![0; frame_size];
    reader.read_exact(&mut frame).await.context("read frame")?;
    Ok(frame)
}

pub async fn write_raw_frame<W>(writer: &mut W, frame: &[u8]) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    if frame.is_empty() || frame.len() > MAX_FRAME_SIZE {
        bail!("invalid frame length: {}", frame.len());
    }
    writer
        .write_u32(frame.len() as u32)
        .await
        .context("write frame length")?;
    writer.write_all(frame).await.context("write frame")?;
    writer.flush().await.context("flush frame")?;
    Ok(())
}

pub async fn read_message<R>(reader: &mut R) -> Result<Message>
where
    R: AsyncRead + Unpin,
{
    let frame = read_raw_frame(reader).await?;
    decode_message(&frame)
}

pub async fn write_message<W>(writer: &mut W, message: &Message) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let frame = encode_message(message)?;
    write_raw_frame(writer, &frame).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::messages::{FileInfo, Hello, ProtocolVersion};

    #[tokio::test]
    async fn frames_messages_over_a_stream() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let expected = Message::Hello(Hello {
            protocol_version: ProtocolVersion::CURRENT,
            peer_id: "test-peer".to_owned(),
            peer_name: Some("macbook".to_owned()),
        });

        write_message(&mut writer, &expected).await.unwrap();
        assert_eq!(read_message(&mut reader).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn frames_file_info_messages_over_a_stream() {
        let (mut writer, mut reader) = tokio::io::duplex(2048);
        let expected = Message::FileInfo(FileInfo {
            transfer_id: "transfer-42".to_owned(),
            filename: "movie.mp4".to_owned(),
            file_size: 1048576,
            chunk_size: 65536,
            total_chunks: 16,
            file_hash: "a".repeat(64),
        });

        write_message(&mut writer, &expected).await.unwrap();
        assert_eq!(read_message(&mut reader).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn frames_binary_chunk_data_over_a_stream() {
        let (mut writer, mut reader) = tokio::io::duplex(4096);
        let expected = Message::ChunkData(ChunkData {
            transfer_id: "tx-1".to_owned(),
            chunk_id: 7,
            chunk_hash: "b".repeat(64),
            payload: vec![42u8; 2048],
        });

        write_message(&mut writer, &expected).await.unwrap();
        assert_eq!(read_message(&mut reader).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn rejects_zero_length_frames() {
        let (mut writer, mut reader) = tokio::io::duplex(8);
        writer.write_u32(0).await.unwrap();

        let error = read_message(&mut reader).await.unwrap_err();
        assert!(error.to_string().contains("invalid frame length: 0"));
    }

    #[tokio::test]
    async fn rejects_oversized_frames() {
        let (mut writer, mut reader) = tokio::io::duplex(8);
        writer.write_u32((MAX_FRAME_SIZE + 1) as u32).await.unwrap();

        let error = read_message(&mut reader).await.unwrap_err();
        assert!(error.to_string().contains("invalid frame length"));
    }

    #[tokio::test]
    async fn rejects_malformed_json_frames() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        write_raw_frame(&mut writer, b"{not valid json")
            .await
            .unwrap();

        let error = read_message(&mut reader).await.unwrap_err();
        assert!(error.to_string().contains("decode protocol message"));
    }
}

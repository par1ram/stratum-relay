//! Authenticated Stratum V2 Noise over TCP. Each TCP leg has its own Noise session.

use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use codec_sv2::{
    Decrypted, ENCRYPTED_SV2_FRAME_HEADER_SIZE, EncodableFrame, Handshake, NoiseDecoder,
    NoiseEncoder, SV2_FRAME_PLAINTEXT_CHUNK_SIZE, Transport, TransportDecryptState,
    TransportEncryptState,
};
use framing_sv2::{SV2_FRAME_HEADER_SIZE, SV2_FRAME_MAX_PAYLOAD_SIZE};
use noise_sv2::{
    AEAD_MAC_LEN, ELLSWIFT_ENCODING_SIZE, INITIATOR_EXPECTED_HANDSHAKE_MESSAGE_SIZE, Initiator,
    Responder,
};
use secp256k1::{Keypair, Secp256k1, SecretKey};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf},
    time::timeout,
};

// The responder generates a new ephemeral certificate for each handshake.
const CERT_VALIDITY: Duration = Duration::from_secs(86_400);

/// The exact extension word, including its high channel-message bit, and the unmodified payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub extension_type: u16,
    pub msg_type: u8,
    pub payload: Vec<u8>,
}

impl EncodableFrame for &Frame {
    fn encoded_length(&self) -> usize {
        SV2_FRAME_HEADER_SIZE + self.payload.len()
    }

    fn encode_into(self, dst: &mut [u8]) -> Result<(), framing_sv2::Error> {
        if self.payload.len() > SV2_FRAME_MAX_PAYLOAD_SIZE {
            return Err(framing_sv2::Error::PayloadTooLong(self.payload.len()));
        }
        if dst.len() != self.encoded_length() {
            return Err(framing_sv2::Error::UnexpectedDestinationLength {
                expected: self.encoded_length(),
                actual: dst.len(),
            });
        }
        dst[..2].copy_from_slice(&self.extension_type.to_le_bytes());
        dst[2] = self.msg_type;
        dst[3..6].copy_from_slice(&(self.payload.len() as u32).to_le_bytes()[..3]);
        dst[SV2_FRAME_HEADER_SIZE..].copy_from_slice(&self.payload);
        Ok(())
    }
}

pub struct Connection {
    pub reader: Reader,
    pub writer: Writer,
}

pub struct Reader {
    socket: OwnedReadHalf,
    decoder: NoiseDecoder,
    cipher: Option<TransportDecryptState>,
    received: usize,
    max_wire_bytes: usize,
}

pub struct Writer {
    pub(crate) permit: Option<crate::admission::Route>,
    socket: OwnedWriteHalf,
    encoder: NoiseEncoder,
    cipher: Option<TransportEncryptState>,
    ciphertext: Vec<u8>,
    max_payload: usize,
    deadline: Duration,
}

fn authority(secret: &[u8; 32]) -> Result<Keypair> {
    let private = SecretKey::from_slice(secret).context("invalid SV2 authority private key")?;
    Ok(Keypair::from_secret_key(
        &Secp256k1::signing_only(),
        &private,
    ))
}

pub fn public_key(secret: &[u8; 32]) -> Result<[u8; 32]> {
    Ok(authority(secret)?.x_only_public_key().0.serialize())
}

/// Accept an initiator and authenticate this relay using its local authority.
/// Dropping the handshake future closes its socket.
pub async fn accept(
    mut socket: TcpStream,
    secret: &[u8; 32],
    max_payload: usize,
    deadline: Duration,
) -> Result<Connection> {
    check_max_payload(max_payload)?;
    timeout(deadline, async {
        let mut hello = [0; ELLSWIFT_ENCODING_SIZE];
        socket.read_exact(&mut hello).await?;
        let responder = Responder::new(authority(secret)?, CERT_VALIDITY.as_secs() as u32);
        let (reply, transport) = Handshake::responder(responder)
            .step_1(hello)
            .map_err(|_| anyhow!("invalid SV2 Noise initiator handshake"))?;
        socket.write_all(reply.payload()).await?;
        Ok(Connection::new(socket, transport, max_payload, deadline))
    })
    .await
    .context("SV2 responder handshake timed out")?
}

/// Connect to a responder whose certificate must verify against the pinned authority.
pub async fn connect(
    mut socket: TcpStream,
    pinned_authority: &[u8; 32],
    max_payload: usize,
    deadline: Duration,
) -> Result<Connection> {
    check_max_payload(max_payload)?;
    timeout(deadline, async {
        let initiator = Initiator::from_raw_k(*pinned_authority)
            .map_err(|_| anyhow!("invalid SV2 upstream authority public key"))?;
        let (hello, initiator) = Handshake::initiator(initiator)
            .step_0()
            .map_err(|_| anyhow!("SV2 Noise initiation failed"))?;
        socket.write_all(hello.payload()).await?;
        let mut reply = [0; INITIATOR_EXPECTED_HANDSHAKE_MESSAGE_SIZE];
        socket.read_exact(&mut reply).await?;
        let transport = initiator
            .step_2(reply)
            .map_err(|_| anyhow!("SV2 upstream Noise authentication failed"))?;
        Ok(Connection::new(socket, transport, max_payload, deadline))
    })
    .await
    .context("SV2 initiator handshake timed out")?
}

fn check_max_payload(limit: usize) -> Result<()> {
    ensure!(
        limit <= SV2_FRAME_MAX_PAYLOAD_SIZE,
        "SV2 frame limit exceeds U24"
    );
    Ok(())
}

impl Connection {
    fn new(
        socket: TcpStream,
        transport: Transport,
        max_payload: usize,
        deadline: Duration,
    ) -> Self {
        let (write_cipher, read_cipher) = transport.split();
        let (read, write) = socket.into_split();
        let chunks = max_payload.div_ceil(SV2_FRAME_PLAINTEXT_CHUNK_SIZE);
        Self {
            reader: Reader {
                socket: read,
                decoder: NoiseDecoder::new(),
                cipher: Some(read_cipher),
                received: 0,
                max_wire_bytes: ENCRYPTED_SV2_FRAME_HEADER_SIZE
                    + max_payload
                    + chunks * AEAD_MAC_LEN,
            },
            writer: Writer {
                permit: None,
                socket: write,
                encoder: NoiseEncoder::new(),
                cipher: Some(write_cipher),
                ciphertext: Vec::new(),
                max_payload,
                deadline,
            },
        }
    }
}

impl Reader {
    /// Cancel-safe: the decoder, accepted ciphertext count and cipher nonce survive a `select!`.
    /// Callers can impose a session-specific idle or first-message deadline around this method.
    pub async fn read(&mut self) -> Result<Frame> {
        loop {
            let cipher = self.cipher.take().context("SV2 reader is closed")?;
            match self
                .decoder
                .next_transport_frame(cipher)
                .map_err(|_| anyhow!("invalid encrypted SV2 frame"))?
            {
                Decrypted::Frame(frame, cipher) => {
                    self.cipher = Some(cipher);
                    self.received = 0;
                    let header = frame.header();
                    let mut payload = frame.into_bytes();
                    payload.drain(..SV2_FRAME_HEADER_SIZE);
                    return Ok(Frame {
                        extension_type: header.ext_type(),
                        msg_type: header.msg_type(),
                        payload,
                    });
                }
                Decrypted::Incomplete(cipher) => {
                    // Each read window stops exactly at the header or chunk boundary; the
                    // complete encrypted length increases strictly with plaintext payload size.
                    ensure!(
                        self.received + self.decoder.read_len() <= self.max_wire_bytes,
                        "SV2 payload exceeds configured frame limit"
                    );
                    self.cipher = Some(cipher);
                }
            }
            let n = self.socket.read(self.decoder.read_buf()).await?;
            ensure!(n != 0, "SV2 peer closed the connection");
            self.decoder
                .advance(n)
                .map_err(|_| anyhow!("invalid SV2 codec read window"))?;
            self.received += n;
        }
    }
}

impl Writer {
    /// Writes a complete encrypted frame within one deadline. Cancellation or an I/O error
    /// retires this writer: after a partial TCP write, resending could duplicate a share.
    pub async fn send(&mut self, frame: &Frame) -> Result<()> {
        self.send_on_write(frame, || {}).await
    }

    pub(crate) async fn send_on_write(
        &mut self,
        frame: &Frame,
        on_write: impl FnOnce(),
    ) -> Result<()> {
        ensure!(
            frame.payload.len() <= self.max_payload,
            "SV2 payload exceeds configured frame limit"
        );
        let mut cipher = self.cipher.take().context("SV2 writer is closed")?;
        self.ciphertext.clear();
        self.encoder
            .encode_transport_into(frame, &mut cipher, &mut self.ciphertext)
            .map_err(|_| anyhow!("SV2 frame encryption failed"))?;
        if let Some(permit) = &self.permit {
            permit.charge(self.ciphertext.len()).await?;
        }
        on_write();
        timeout(self.deadline, self.socket.write_all(&self.ciphertext))
            .await
            .context("SV2 frame write timed out")??;
        self.cipher = Some(cipher);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use noise_sv2::NoiseEngine;
    use tokio::{net::TcpListener, time::sleep};

    const SECRET: [u8; 32] = [3; 32];
    const DEADLINE: Duration = Duration::from_secs(5);

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, server) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        (client.unwrap(), server.unwrap().0)
    }

    // Independent peer directly uses the Noise engine and the wire layout from SV2 §4.6.
    async fn raw_initiator(mut socket: TcpStream) -> (TcpStream, NoiseEngine) {
        let mut role = Initiator::from_raw_k(public_key(&SECRET).unwrap()).unwrap();
        socket.write_all(&role.step_0().unwrap()).await.unwrap();
        let mut reply = [0; INITIATOR_EXPECTED_HANDSHAKE_MESSAGE_SIZE];
        socket.read_exact(&mut reply).await.unwrap();
        (socket, role.step_2(reply).unwrap())
    }

    async fn raw_responder(mut socket: TcpStream) -> (TcpStream, NoiseEngine) {
        let mut hello = [0; ELLSWIFT_ENCODING_SIZE];
        socket.read_exact(&mut hello).await.unwrap();
        let mut role =
            Responder::from_authority_kp(&public_key(&SECRET).unwrap(), &SECRET, DEADLINE).unwrap();
        let (reply, engine) = role.step_1(hello).unwrap();
        socket.write_all(&reply).await.unwrap();
        (socket, engine)
    }

    fn wire_frame(engine: &mut NoiseEngine, frame: &Frame) -> Vec<u8> {
        let [lo, hi] = frame.extension_type.to_le_bytes();
        let [a, b, c, _] = (frame.payload.len() as u32).to_le_bytes();
        let mut wire = vec![lo, hi, frame.msg_type, a, b, c];
        engine.encrypt(&mut wire).unwrap();
        for chunk in frame.payload.chunks(65_519) {
            let mut sealed = chunk.to_vec();
            engine.encrypt(&mut sealed).unwrap();
            wire.extend_from_slice(&sealed);
        }
        wire
    }

    async fn raw_read(socket: &mut TcpStream, engine: &mut NoiseEngine) -> Frame {
        let mut header = vec![0; 22];
        socket.read_exact(&mut header).await.unwrap();
        engine.decrypt(&mut header).unwrap();
        let size = u32::from_le_bytes([header[3], header[4], header[5], 0]) as usize;
        let mut payload = Vec::new();
        while payload.len() < size {
            let len = (size - payload.len()).min(65_519);
            let mut chunk = vec![0; len + 16];
            socket.read_exact(&mut chunk).await.unwrap();
            engine.decrypt(&mut chunk).unwrap();
            payload.extend_from_slice(&chunk);
        }
        Frame {
            extension_type: u16::from_le_bytes([header[0], header[1]]),
            msg_type: header[2],
            payload,
        }
    }

    fn sample(size: usize) -> Frame {
        Frame {
            extension_type: 0xd7cf,
            msg_type: 0xa2,
            payload: (0..size).map(|i| (i % 251) as u8).collect(),
        }
    }

    #[tokio::test]
    async fn encrypted_relay_interoperates_on_both_legs_and_preserves_wire_headers() {
        timeout(DEADLINE, async {
            let (miner_socket, relay_down) = pair().await;
            let (relay_up, pool_socket) = pair().await;
            let pin = public_key(&SECRET).unwrap();
            let (miner, down, up, pool) = tokio::join!(
                raw_initiator(miner_socket),
                accept(relay_down, &SECRET, 200_000, DEADLINE),
                connect(relay_up, &pin, 200_000, DEADLINE),
                raw_responder(pool_socket)
            );
            let (mut miner, mut miner_engine) = miner;
            let (mut pool, mut pool_engine) = pool;
            let (mut down, mut up) = (down.unwrap(), up.unwrap());
            let mining = async {
                for size in [0, 1, 65_519, 65_520, 135_000] {
                    let frame = sample(size);
                    miner
                        .write_all(&wire_frame(&mut miner_engine, &frame))
                        .await
                        .unwrap();
                    assert_eq!(raw_read(&mut miner, &mut miner_engine).await, frame);
                }
            };
            let relay = async {
                for _ in 0..5 {
                    up.writer
                        .send(&down.reader.read().await.unwrap())
                        .await
                        .unwrap();
                    down.writer
                        .send(&up.reader.read().await.unwrap())
                        .await
                        .unwrap();
                }
            };
            let pooling = async {
                for size in [0, 1, 65_519, 65_520, 135_000] {
                    let frame = raw_read(&mut pool, &mut pool_engine).await;
                    assert_eq!(frame, sample(size));
                    pool.write_all(&wire_frame(&mut pool_engine, &frame))
                        .await
                        .unwrap();
                }
            };
            tokio::join!(mining, relay, pooling);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancelled_reads_resume_mid_header_and_mid_payload() {
        timeout(DEADLINE, async {
            let (peer, relay) = pair().await;
            let ((mut peer, mut engine), relay) = tokio::join!(
                raw_initiator(peer),
                accept(relay, &SECRET, 100_000, DEADLINE)
            );
            let mut reader = relay.unwrap().reader;
            let expected = sample(70_000);
            let wire = wire_frame(&mut engine, &expected);
            peer.write_all(&wire[..11]).await.unwrap();
            assert!(
                timeout(Duration::from_millis(10), reader.read())
                    .await
                    .is_err()
            );
            peer.write_all(&wire[11..111]).await.unwrap();
            assert!(
                timeout(Duration::from_millis(10), reader.read())
                    .await
                    .is_err()
            );
            tokio::join!(
                async { peer.write_all(&wire[111..]).await.unwrap() },
                async { assert_eq!(reader.read().await.unwrap(), expected) }
            );
            peer.write_all(&wire_frame(&mut engine, &sample(2)))
                .await
                .unwrap();
            assert_eq!(reader.read().await.unwrap(), sample(2));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn frame_limit_rejects_oversize_from_the_encrypted_header() {
        timeout(DEADLINE, async {
            let (peer, relay) = pair().await;
            let ((mut peer, mut engine), relay) =
                tokio::join!(raw_initiator(peer), accept(relay, &SECRET, 32, DEADLINE));
            let mut relay = relay.unwrap();
            assert!(relay.writer.send(&sample(33)).await.is_err());
            relay.writer.send(&sample(32)).await.unwrap();
            assert_eq!(raw_read(&mut peer, &mut engine).await, sample(32));
            peer.write_all(&wire_frame(&mut engine, &sample(33))[..22])
                .await
                .unwrap();
            let err = relay.reader.read().await.unwrap_err();
            assert!(err.to_string().contains("frame limit"), "{err}");
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn wrong_authority_is_rejected_and_incomplete_handshake_expires() {
        let (client, server) = pair().await;
        let wrong_pin = public_key(&[4; 32]).unwrap();
        let (client, _) = tokio::join!(
            connect(client, &wrong_pin, 1024, DEADLINE),
            raw_responder(server)
        );
        assert!(client.err().unwrap().to_string().contains("authentication"));
        let (_client, server) = pair().await;
        assert!(
            accept(server, &SECRET, 1024, Duration::from_millis(15))
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("timed out")
        );
    }

    #[tokio::test]
    async fn cancelled_partial_write_retires_writer() {
        timeout(DEADLINE, async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = tokio::net::TcpSocket::new_v4().unwrap();
            local.set_send_buffer_size(4096).unwrap();
            let (relay, pool) = tokio::join!(local.connect(listener.local_addr().unwrap()), listener.accept());
            let pin = public_key(&SECRET).unwrap();
            let (relay, (mut pool, _engine)) = tokio::join!(connect(relay.unwrap(), &pin, 2_000_000, DEADLINE), raw_responder(pool.unwrap().0));
            let mut writer = relay.unwrap().writer;
            let frame = sample(2_000_000);
            let mut first_byte = [0u8; 1];
            tokio::select! {
                result = writer.send(&frame) => panic!("expected a partial write: {result:?}"),
                _ = async { pool.read_exact(&mut first_byte).await.unwrap(); sleep(Duration::from_millis(2)).await; } => {}
            }
            assert!(writer.send(&sample(0)).await.unwrap_err().to_string().contains("closed"));
        }).await.unwrap();
    }
}

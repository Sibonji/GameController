use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::Duration,
};

use anyhow::Result;
use bytes::Bytes;
use tokio::{net::UdpSocket, sync::watch, time::interval};

use game_controller_core::types::{Game, League, Params};
use game_controller_msgs::{ControlMessage, HlControlMessage, CONTROL_MESSAGE_PORT};

/// This struct represents a sender for control messages. The messages are sent as UDP packets to
/// the given destination address. The states to be sent are obtained from a [tokio::sync::watch]
/// channel. This struct works both for sending to players and sending to monitor applications. The
/// caller can select what is desired by supplying an appropriate destination address and the flag.
pub struct ControlMessageSender {
    socket: UdpSocket,
    params: Params,
    game_receiver: watch::Receiver<Game>,
    to_monitor: bool,
}

impl ControlMessageSender {
    /// The period at which control messages are sent.
    const SEND_INTERVAL: Duration = Duration::from_millis(500);

    /// This function creates a new sender for control messages.
    pub async fn new(
        address: IpAddr,
        params: Params,
        game_receiver: watch::Receiver<Game>,
        to_monitor: bool,
    ) -> Result<Self> {
        Ok(Self {
            socket: {
                let socket = UdpSocket::bind((
                    match address {
                        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                    },
                    0u16,
                ))
                .await?;
                socket.set_broadcast(true)?;
                socket.connect((address, CONTROL_MESSAGE_PORT)).await?;
                socket
            },
            params,
            game_receiver,
            to_monitor,
        })
    }

    /// This function runs the sender indefinitely.
    pub async fn run(&self) {
        let mut interval = interval(Self::SEND_INTERVAL);
        let mut packet_number: u8 = 0;
        loop {
            interval.tick().await;
            // ADD LOGGING HERE: Before sending
            // Robots/players (when to_monitor = false)
            // Monitor applications (when to_monitor = true)
            // println!("SENDING CONTROL MESSAGE - Packet: {}, ToMonitor: {}, League: {:?}", packet_number, self.to_monitor, self.params.competition.league);
    
            // It would be better if the timers were updated to the current time before
            // serialization. At the moment, this is not necessary because the main thread updates
            // the state each time a (rounded) timer crosses a second boundary. However, this tight
            // coupling between the fact that timers are sent as seconds and the main logic is
            // undesirable.
            
            let buffer: Bytes = match self.params.competition.league {
                League::Spl => ControlMessage::new(
                    &self.game_receiver.borrow(),
                    &self.params,
                    packet_number,
                    self.to_monitor,
                )
                .into(),
                League::Humanoid => HlControlMessage::new(
                    &self.game_receiver.borrow(),
                    &self.params,
                    packet_number,
                    self.to_monitor,
                )
                .into(),
            };
            // Before sending
            let buffer_preview: String = buffer.iter()
                .take(16) // First 16 bytes
                .map(|b| format!("{:02x}", b))
                .collect::<Vec<String>>()
                .join(" ");

            println!("SENDING CONTROL MESSAGE - Packet: {}, ToMonitor: {}, League: {:?}, Buffer Preview: {}...", packet_number, self.to_monitor, self.params.competition.league, buffer_preview);
            
            match self.socket.send(&buffer).await {
                Ok(bytes_sent) => {
                    // ADD LOGGING HERE: Successful send
                    println!("Successfully sent {} bytes", bytes_sent);                }
                Err(e) => {
                    // ADD LOGGING HERE: Send error
                    eprintln!("Failed to send control message: {}", e);
                }
            };
            packet_number = packet_number.wrapping_add(1);
        }
    }
}

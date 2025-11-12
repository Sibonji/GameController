use std::{
    cmp::min,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
};

use anyhow::Result;
use bytes::Bytes;
use tokio::{net::UdpSocket, sync::mpsc};

use game_controller_msgs::{MONITOR_REQUEST_PORT, MONITOR_REQUEST_SIZE};

use crate::Event;

/// This struct represents a receiver for monitor requests. It listens only on the given local
/// address. Received messages are passed to the caller as events in a [tokio::sync::mpsc] channel.
pub struct MonitorRequestReceiver {
    socket: UdpSocket,
    event_sender: mpsc::UnboundedSender<Event>,
}

impl MonitorRequestReceiver {
    /// This function creates a new receiver for monitor requests.
    pub async fn new(address: IpAddr, event_sender: mpsc::UnboundedSender<Event>) -> Result<Self> {
        println!("Initializing MonitorRequestReceiver on port {}", MONITOR_REQUEST_PORT);
        Ok(Self {
            socket: UdpSocket::bind((
                match address {
                    IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                    IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                },
                MONITOR_REQUEST_PORT,
            ))
            .await?,
            event_sender,
        })
    }

    /// This function runs the receiver until an error occurs.
    pub async fn run(&self) -> Result<()> {
        println!("MonitorRequestReceiver started listening for requests");
        let mut buffer = vec![0u8; MONITOR_REQUEST_SIZE + 1];
        let mut request_count = 0u32;
        
        loop {
            let (length, address) = crate::workaround::recv_from(&self.socket, &mut buffer).await?;
            request_count += 1;
            
            // Log basic request info
            println!("RECEIVED MONITOR REQUEST #{} - From: {}, Length: {} bytes", 
                request_count, address, length);
            
            // Log buffer content preview
            let buffer_preview: String = buffer[0..min(length, 16)] // First 16 bytes or less
                .iter()
                .map(|b| format!("{:02x}", b))
                .collect::<Vec<String>>()
                .join(" ");
            
            println!("Request data preview: {}...", buffer_preview);
            
            // Log if request was too long
            if length > MONITOR_REQUEST_SIZE {
                println!("WARNING: Monitor request exceeded maximum size ({} > {})", 
                    length, MONITOR_REQUEST_SIZE);
            }
            
            // Send the event
            match self.event_sender.send(Event::MonitorRequest {
                host: address.ip(),
                data: Bytes::copy_from_slice(&buffer[0..min(length, MONITOR_REQUEST_SIZE)]),
                too_long: length > MONITOR_REQUEST_SIZE,
            }) {
                Ok(()) => {
                    println!("Successfully queued monitor request event");
                }
                Err(e) => {
                    eprintln!("ERROR: Failed to send monitor request event to channel: {}", e);
                    // You might want to break or handle this error differently
                }
            }
        }
    }
}

use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::mpsc::{self, TryRecvError};
use std::thread;
use std::time::Duration;

const LOCAL: &str = "127.0.0.1:6000";
const MESSAGE_SIZE: usize = 32;

fn main() {
    let mut client = TcpStream::connect(LOCAL).expect("Stream failed to connect");
    client
        .set_nonblocking(true)
        .expect("Failed to initiate non-blocking");

    let (tx, rx) = mpsc::channel::<String>();

    let mut client_clone = client.try_clone().expect("Failed to clone client");

    thread::spawn(move || loop {
        let mut buff = vec![0; MESSAGE_SIZE];

        match client_clone.read_exact(&mut buff) {
            Ok(_) => {
                let msg = buff
                    .into_iter()
                    .take_while(|&x| x != 0)
                    .collect::<Vec<u8>>();

                let msg = String::from_utf8_lossy(&msg);
                println!("message recv: {}", msg);
            }
            Err(ref err) if err.kind() == ErrorKind::WouldBlock => {}
            Err(_) => {
                println!("Connection with server was severed");
                break;
            }
        }

        match rx.try_recv() {
            Ok(msg) => {
                let mut buff = msg.into_bytes();
                buff.resize(MESSAGE_SIZE, 0);

                if client_clone.write_all(&buff).is_err() {
                    break;
                }

                println!("message sent");
            }
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => break,
        }

        thread::sleep(Duration::from_millis(100));
    });

    println!("Write a message (:quit to exit)");

    loop {
        let mut buff = String::new();
        io::stdin()
            .read_line(&mut buff)
            .expect("Reading from stdin failed");

        let msg = buff.trim().to_string();

        if msg == ":quit" || tx.send(msg).is_err() {
            break;
        }
    }

    println!("bye bye");
}

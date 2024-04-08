use std::error::Error;
//use std::io::{BufRead, BufReader, Write};
//use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;

use tokio::io::{BufReader, AsyncBufReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
//use tokio::macros::support::Future;

use crate::task::Task;

pub trait ServerTrait {
    async fn start_server(
        &self,
        address: String,
        tx: mpsc::Sender<Result<(), Box<dyn Error + Send>>>,
    ) -> ();
}

pub struct Server;

impl ServerTrait for Server {
    async fn start_server(
        &self,
        address: String,
        tx: mpsc::Sender<Result<(), Box<dyn Error + Send>>>,
    )-> (){
        println!("Starting the server");
        let listener = TcpListener::bind(address).await;

        match listener {
            Ok(_) => tx.send(Ok(())).unwrap(),
            Err(e) => {
                println!("here {}", e);
                tx.send(Err(Box::new(e))).unwrap();
                return;
            }
        }
        // async so can do taskS concurrently, AND multi-threading, 40 worker threads
        // 2.978625939s for "cargo run 8080 1 5 5"
        // 9.819430662s for "cargo run 8080 1 10 20"
        let listen = listener.unwrap();
        loop {
            let stream = listen.accept().await;
            match stream {
                Ok(stream) => {
                    tokio::spawn(async move {
                        //std::mem::drop(Self::handle_connection(stream.0).await);
                        Self::handle_connection(stream.0).await;
                    });
                }
                Err(e) => {
                    eprintln!("Error accepting connection: {}", e);
                }
            }
        }
        

        /*
        // async so can do taskS concurrently, but all on 1 thread
        // 5.835483058s for "cargo run 8080 1 5 5"
        let listen = listener.unwrap();
        loop {
            let stream = listen.accept().await;
            match stream {
                Ok(stream) => {
                    (Self::handle_connection(stream.0).await);
                }
                Err(e) => {
                    eprintln!("Error accepting connection: {}", e);
                }
            }
        }
        */
    }
}


impl Server {
    async fn handle_connection(mut stream: TcpStream) {
        loop {
            let mut buf_reader = BufReader::new(&mut stream);
            let mut line = String::new();
            match buf_reader.read_line(&mut line).await {
                Ok(0) => {
                    return;
                }
                Ok(_) => {
                    let response = Self::get_task_value(line).await;
                    if let Some(r) = response {
                        //println!("{}",r);
                        stream.write(&[r]).await.unwrap();
                    }
                }
                Err(e) => {
                    eprintln!("Unable to get command due to: {}", e);
                    return;
                }
            }
        }
    }
// -> Future<Result<u8, Box<dyn std::error::Error>>> 
    async fn get_task_value(buf: String) -> Option<u8> {
        let try_parse = async {
            let numbers: Vec<&str> = buf.trim().split(':').collect();
            let task_type = numbers.first().unwrap().parse::<u8>()?;
            let seed = numbers.last().unwrap().parse::<u64>()?;
            //println!("{}",task_type);
            //println!("thread: {:?} start task type {:?}", std::thread::current().id(), task_type);
            let result = Task::execute_async(task_type, seed).await;
            //println!("thread: {:?} finish task type {:?}", std::thread::current().id(), task_type);
            Ok::<u8, Box<dyn std::error::Error>>(result)
        };
        match try_parse.await {
            Ok(r) => Some(r),
            Err(_) => None
        }
    }
}

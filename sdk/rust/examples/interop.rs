use gossip_client::{Error, Gossip};
use serde_json::{Value, json};
use std::io::{self, Write};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let cfg: Value = serde_json::from_reader(io::stdin()).unwrap();
    let field = |key: &str| cfg[key].as_str().unwrap();
    let client = Gossip::new(field("origin"), field("project"), field("token"))?;
    let name = field("name");
    let send = || client.send("project", json!({"name":name}), name, "message");
    match field("mode") {
        "write" => {
            client.join(&[name]).await?;
            let one = send().await?;
            assert_eq!(send().await?, one);
            client
                .remember(&format!("interoperability {name}"), "note", &[])
                .await?;
            println!("{one}");
        }
        "read" => println!(
            "{}",
            json!([
                client.replay("project", 0).await?,
                client.recall("interoperability").await?
            ])
        ),
        "listen" => {
            let mut stream = client
                .subscribe("project", cfg["after"].as_i64().unwrap())
                .await?;
            for _ in 0..2 {
                println!("{}", stream.next_event().await?);
                io::stdout().flush().unwrap();
            }
        }
        "deny" => {
            if let Err(Error::Status(code)) = client.replay("project", 0).await {
                println!("{code}")
            }
        }
        "unavailable" => {
            if let Err(Error::Status(code)) = client.remember("single attempt", "note", &[]).await {
                println!("{code}")
            }
        }
        "retry" => println!("{}", send().await?),
        _ => return Err(Error::Configuration),
    }
    Ok(())
}
